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

#include <algorithm>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "arrow/buffer.h"
#include "arrow/io/memory.h"
#include "fmt/format.h"
#include "paimon/cache/cache.h"
#include "paimon/common/utils/arrow/arrow_input_stream_adapter.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/format/parquet/parquet_file_batch_reader.h"
#include "paimon/format/parquet/parquet_format_defs.h"
#include "paimon/format/parquet/parquet_input_stream.h"
#include "paimon/format/read_hints.h"
#include "paimon/format/reader_builder.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/memory/memory_segment.h"
#include "paimon/reader/file_batch_reader.h"
#include "paimon/result.h"
#include "parquet/file_reader.h"
#include "parquet/metadata.h"

namespace paimon::parquet {

/// Immutable parsed Parquet footer plus precomputed page-index ranges cached under
/// `CacheKind::DATA_FILE_FOOTER` via `ObjectCacheValue<CachedParquetFooter>`.
struct CachedParquetFooter {
    // Keep allocator pools alive until file_metadata is destroyed, because
    // parquet::FileMetaData retains ReaderProperties referencing a raw arrow::MemoryPool*.
    // Members are destroyed in reverse declaration order.
    std::shared_ptr<MemoryPool> pool;
    std::shared_ptr<arrow::MemoryPool> arrow_pool;
    std::shared_ptr<::parquet::FileMetaData> file_metadata;
    std::shared_ptr<const std::map<int64_t, int64_t>> page_index_ranges;
};

class ParquetReaderBuilder : public RowGroupFilterReaderBuilder {
 public:
    ParquetReaderBuilder(const std::map<std::string, std::string>& options, int32_t batch_size)
        : batch_size_(batch_size),
          pool_(GetDefaultPool()),
          arrow_pool_(GetArrowPool(pool_)),
          options_(options) {}

    ReaderBuilder* WithMemoryPool(const std::shared_ptr<MemoryPool>& pool) override {
        pool_ = pool;
        if (pool == nullptr) {
            arrow_pool_.reset();
        } else {
            arrow_pool_ = GetArrowPool(pool);
        }
        return this;
    }

    ReaderBuilder* WithCache(const std::shared_ptr<Cache>& cache) override {
        cache_ = cache;
        return this;
    }

    ReaderBuilder* WithReadHints(const std::optional<ReadHints>& hints) override {
        hints_ = hints;
        return this;
    }

    Result<std::unique_ptr<FileBatchReader>> Build(
        const std::shared_ptr<InputStream>& path) const override {
        if (pool_ == nullptr) {
            return Status::Invalid("Parquet reader memory pool is nullptr");
        }
        try {
            PAIMON_ASSIGN_OR_RAISE(int64_t file_length, path->Length());
            std::string file_uri;
            if (cache_) {
                Result<std::string> file_uri_result = path->GetUri();
                if (file_uri_result.ok()) {
                    file_uri = std::move(file_uri_result).value();
                }
            }
            auto input_stream = std::make_shared<ParquetInputStream>(path, file_length, arrow_pool_,
                                                                     pool_, cache_, file_uri);
            auto storage_read_bytes = input_stream->StorageReadBytes();
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CachedParquetFooter> cached_footer,
                                   GetCachedParquetFooter(input_stream, file_uri));
            std::shared_ptr<::parquet::FileMetaData> file_metadata;
            if (cached_footer && cached_footer->file_metadata) {
                // Aliasing shared_ptr ensures cached_footer (and its allocator pools) strictly
                // outlives file_metadata even if the cache evicts the entry mid-read.
                file_metadata = std::shared_ptr<::parquet::FileMetaData>(
                    cached_footer, cached_footer->file_metadata.get());
                if (!file_metadata->is_encryption_algorithm_set()) {
                    if (cached_footer->page_index_ranges) {
                        input_stream->SetPageIndexRanges(cached_footer->page_index_ranges);
                    } else {
                        input_stream->SetPageIndexRanges(*file_metadata);
                    }
                }
            }
            return ParquetFileBatchReader::Create(
                std::move(input_stream), options_, batch_size_, std::move(file_metadata),
                std::move(storage_read_bytes), arrow_pool_, hints_);
        }
        PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("ParquetReaderBuilder::Build")
    }

 private:
    static int64_t EstimateFooterMemoryUsage(const ::parquet::FileMetaData& metadata,
                                             const std::map<int64_t, int64_t>& page_index_ranges) {
        constexpr int64_t kMaxWeight = std::numeric_limits<int64_t>::max();
        constexpr int64_t kMapNodeBytes = 64;
        // Parsed Thrift FileMetaData + SchemaDescriptor occupies roughly 2x the serialized
        // footer size in memory, plus map node overhead for page_index_ranges.
        int64_t footer_bytes = std::max<int64_t>(0, static_cast<int64_t>(metadata.size()));
        int64_t weighted_footer = footer_bytes > kMaxWeight / 2 ? kMaxWeight : footer_bytes * 2;
        int64_t range_count = static_cast<int64_t>(page_index_ranges.size());
        int64_t remaining = kMaxWeight - weighted_footer;
        int64_t ranges_bytes =
            range_count > remaining / kMapNodeBytes ? remaining : range_count * kMapNodeBytes;
        return std::max<int64_t>(1, weighted_footer + ranges_bytes);
    }

    static Result<std::shared_ptr<::parquet::FileMetaData>> ParseParquetMetadataFooter(
        const MemorySegment& segment, const ::parquet::ReaderProperties& reader_properties) {
        if (segment.Data() == nullptr || segment.Size() <= 0) {
            return Status::Invalid("Parquet metadata cache value is empty");
        }

        auto buffer = std::make_shared<arrow::Buffer>(
            reinterpret_cast<const uint8_t*>(segment.Data()), segment.Size());
        auto buffer_reader = std::make_shared<arrow::io::BufferReader>(buffer);
        std::shared_ptr<::parquet::FileMetaData> metadata =
            ::parquet::ParquetFileReader::Open(buffer_reader, reader_properties)->metadata();
        if (metadata == nullptr) {
            return Status::Invalid("Failed to parse parquet metadata footer");
        }
        return metadata;
    }

    Result<std::shared_ptr<CachedParquetFooter>> GetCachedParquetFooter(
        const std::shared_ptr<arrow::io::RandomAccessFile>& input_stream,
        const std::string& file_uri) const {
        if (!cache_ || file_uri.empty()) {
            return std::shared_ptr<CachedParquetFooter>();
        }
        // Build cached ReaderProperties/FileMetaData with process-lifetime GetDefaultPool() so
        // global cache entries never pin caller-scoped transient memory pools.
        std::shared_ptr<MemoryPool> cache_pool = GetDefaultPool();
        std::shared_ptr<arrow::MemoryPool> cache_arrow_pool = GetArrowPool(cache_pool);
        PAIMON_ASSIGN_OR_RAISE(
            ::parquet::ReaderProperties reader_properties,
            ParquetFileBatchReader::CreateReaderProperties(cache_arrow_pool, options_, hints_));
        if (reader_properties.file_decryption_properties() != nullptr) {
            // Encrypted FileMetaData holds a mutable InternalFileDecryptor whose keys are wiped
            // on reader Close(); do not share parsed metadata across readers.
            return std::shared_ptr<CachedParquetFooter>();
        }

        static constexpr char kEncryptedFooterCacheBypass[] =
            "Encrypted parquet footer is not cached";
        auto cache_key = CacheKey::ForKind(file_uri, /*position=*/-1, /*length=*/-1,
                                           CacheKind::DATA_FILE_FOOTER);
        std::shared_ptr<CachedParquetFooter> uncached_encrypted_footer;
        auto supplier =
            [&input_stream, &uncached_encrypted_footer, reader_properties, cache_pool,
             cache_arrow_pool](
                const std::shared_ptr<CacheKey>&) -> Result<std::shared_ptr<CacheValue>> {
            try {
                std::shared_ptr<::parquet::FileMetaData> metadata =
                    ::parquet::ParquetFileReader::Open(input_stream, reader_properties)->metadata();
                if (metadata == nullptr) {
                    return Status::Invalid("Failed to read parquet metadata");
                }
                if (metadata->is_encryption_algorithm_set()) {
                    uncached_encrypted_footer = std::make_shared<CachedParquetFooter>(
                        CachedParquetFooter{cache_pool, cache_arrow_pool, std::move(metadata),
                                            /*page_index_ranges=*/nullptr});
                    return Status::NotImplemented(kEncryptedFooterCacheBypass);
                }
                // Touch getters eagerly before publishing to the shared cache.
                (void)metadata->schema();
                (void)metadata->key_value_metadata();
                auto page_index_ranges = ParquetInputStream::ComputePageIndexRanges(*metadata);
                auto cached_footer = std::make_shared<CachedParquetFooter>(
                    CachedParquetFooter{cache_pool, cache_arrow_pool, std::move(metadata),
                                        std::move(page_index_ranges)});
                int64_t memory_usage = EstimateFooterMemoryUsage(*cached_footer->file_metadata,
                                                                 *cached_footer->page_index_ranges);
                return std::make_shared<ObjectCacheValue<CachedParquetFooter>>(
                    std::move(cached_footer), CacheCallback(), memory_usage);
            }
            PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("ParquetReaderBuilder::GetCachedParquetFooter")
        };

        Result<std::shared_ptr<CacheValue>> cache_result = cache_->Get(cache_key, supplier);
        if (uncached_encrypted_footer != nullptr) {
            return uncached_encrypted_footer;
        }
        if (!cache_result.ok() && cache_result.status().IsNotImplemented() &&
            cache_result.status().message().find(kEncryptedFooterCacheBypass) !=
                std::string::npos) {
            // A concurrent waiter in a single-flight/coalescing Cache can observe the bypass
            // status produced by another caller's supplier without running its own supplier.
            // Fall back cleanly to opening the file directly without cached metadata.
            return std::shared_ptr<CachedParquetFooter>();
        }
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CacheValue> cache_value, std::move(cache_result));
        if (auto cached_footer = CacheValue::Get<CachedParquetFooter>(cache_value)) {
            if (cached_footer->file_metadata == nullptr) {
                return Status::Invalid("Parquet metadata cache value has null FileMetaData");
            }
            return cached_footer;
        }
        // Backward-compatible fallback for callers/tests populating MemorySegmentCacheValue.
        if (auto segment = CacheValue::Get<const MemorySegment>(cache_value)) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<::parquet::FileMetaData> metadata,
                                   ParseParquetMetadataFooter(*segment, reader_properties));
            std::shared_ptr<const std::map<int64_t, int64_t>> page_index_ranges;
            if (!metadata->is_encryption_algorithm_set()) {
                page_index_ranges = ParquetInputStream::ComputePageIndexRanges(*metadata);
            }
            return std::make_shared<CachedParquetFooter>(CachedParquetFooter{
                cache_pool, cache_arrow_pool, std::move(metadata), std::move(page_index_ranges)});
        }
        return Status::Invalid("Parquet metadata cache returned an invalid value type");
    }

    int32_t batch_size_ = -1;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
    std::map<std::string, std::string> options_;
    std::shared_ptr<Cache> cache_;
    std::optional<ReadHints> hints_;
};

}  // namespace paimon::parquet
