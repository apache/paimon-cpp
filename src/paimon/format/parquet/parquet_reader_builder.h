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

#include <cstdint>
#include <cstring>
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
#include "paimon/format/cached_reader_builder.h"
#include "paimon/format/parquet/parquet_file_batch_reader.h"
#include "paimon/format/parquet/parquet_format_defs.h"
#include "paimon/format/parquet/parquet_input_stream.h"
#include "paimon/format/read_hints.h"
#include "paimon/fs/file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/memory/memory_segment.h"
#include "paimon/reader/file_batch_reader.h"
#include "paimon/result.h"
#include "parquet/file_reader.h"
#include "parquet/file_writer.h"

namespace paimon::parquet {

class ParquetReaderBuilder : public CachedReaderBuilder {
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

    ReaderBuilder* WithReadHints(const std::optional<ReadHints>& hints) override {
        hints_ = hints;
        return this;
    }

    Result<std::shared_ptr<CacheKey>> GetReaderCacheKey(const std::string& uri) const override {
        if (uri.empty()) {
            return Status::Invalid("Parquet reader cache requires a non-empty input URI");
        }
        return CacheKey::ForKind(uri, /*position=*/-1, /*length=*/-1, CacheKind::DATA_FILE_FOOTER);
    }

    // TODO(xinyu.lxy): Preload the footer and all column and offset indexes into a single
    // cache entry per file.
    Result<std::shared_ptr<CacheValue>> PreloadCache(
        const std::shared_ptr<InputStream>& input) const override {
        if (!cache_ || !input || !pool_) {
            return Status::Invalid(
                "Parquet cache preloading requires a cache, input stream and memory pool");
        }
        try {
            PAIMON_ASSIGN_OR_RAISE(std::string uri, input->GetUri());
            PAIMON_ASSIGN_OR_RAISE(
                ::parquet::ReaderProperties properties,
                ParquetFileBatchReader::CreateReaderProperties(arrow_pool_, options_, hints_));
            return PreloadCache(input, uri, properties, /*stream=*/nullptr);
        }
        PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("ParquetReaderBuilder::PreloadCache")
    }

    Result<std::unique_ptr<FileBatchReader>> Build(
        const std::shared_ptr<InputStream>& path) const override {
        if (pool_ == nullptr) {
            return Status::Invalid("Parquet reader memory pool is nullptr");
        }
        try {
            PAIMON_ASSIGN_OR_RAISE(int64_t file_length, path->Length());
            const auto file_uri = GetCacheUriIfAvailable(*path);
            auto input_stream = std::make_shared<ParquetInputStream>(path, file_length, arrow_pool_,
                                                                     pool_, cache_, file_uri);
            auto storage_read_bytes = input_stream->StorageReadBytes();
            std::shared_ptr<::parquet::FileMetaData> file_metadata;
            if (file_uri.has_value()) {
                PAIMON_ASSIGN_OR_RAISE(
                    ::parquet::ReaderProperties properties,
                    ParquetFileBatchReader::CreateReaderProperties(arrow_pool_, options_, hints_));
                // Reuse the reader's stream so footer reads count towards storageReadBytes.
                PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CacheValue> value,
                                       PreloadCache(path, *file_uri, properties, input_stream));
                auto segment = CacheValue::Get<const MemorySegment>(value);
                PAIMON_ASSIGN_OR_RAISE(file_metadata,
                                       ParseParquetMetadataFooter(*segment, properties));
                input_stream->SetPageIndexRanges(*file_metadata);
            }
            return ParquetFileBatchReader::Create(
                std::move(input_stream), options_, batch_size_, std::move(file_metadata),
                std::move(storage_read_bytes), arrow_pool_, hints_);
        }
        PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("ParquetReaderBuilder::Build")
    }

 private:
    // TODO(xinyu.lxy): Cache parsed FileMetaData, ColumnIndex and OffsetIndex objects to
    // avoid repeated deserialization across readers.
    Result<MemorySegment> SerializeParquetMetadataFooter(
        const std::shared_ptr<arrow::io::RandomAccessFile>& input_stream,
        const ::parquet::ReaderProperties& reader_properties,
        const std::shared_ptr<arrow::MemoryPool>& arrow_pool) const {
        constexpr int64_t kParquetFooterSize = 8;

        std::shared_ptr<::parquet::FileMetaData> metadata =
            ::parquet::ParquetFileReader::Open(input_stream, reader_properties)->metadata();
        if (metadata == nullptr) {
            return Status::Invalid("Failed to read parquet metadata");
        }

        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            std::shared_ptr<arrow::io::BufferOutputStream> output_stream,
            arrow::io::BufferOutputStream::Create(metadata->size() + kParquetFooterSize,
                                                  arrow_pool.get()));
        ::parquet::WriteFileMetaData(*metadata, output_stream.get());
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Buffer> metadata_footer,
                                          output_stream->Finish());

        MemorySegment segment = AllocateParquetCacheSegment(metadata_footer->size(), pool_);
        std::memcpy(segment.MutableData(), metadata_footer->data(), metadata_footer->size());
        return segment;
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

    Result<std::shared_ptr<CacheValue>> PreloadCache(
        const std::shared_ptr<InputStream>& input, const std::string& uri,
        const ::parquet::ReaderProperties& properties,
        const std::shared_ptr<arrow::io::RandomAccessFile>& stream) const {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CacheKey> key, GetReaderCacheKey(uri));
        auto supplier =
            [this, input, properties,
             stream](const std::shared_ptr<CacheKey>&) -> Result<std::shared_ptr<CacheValue>> {
            auto file = stream;
            if (!file) {
                PAIMON_ASSIGN_OR_RAISE(int64_t length, input->Length());
                file = std::make_shared<ArrowInputStreamAdapter>(input, length, arrow_pool_);
            }
            PAIMON_ASSIGN_OR_RAISE(MemorySegment segment,
                                   SerializeParquetMetadataFooter(file, properties, arrow_pool_));
            return std::make_shared<MemorySegmentCacheValue>(segment, CacheCallback());
        };
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CacheValue> value, cache_->Get(key, supplier));
        if (!CacheValue::Get<const MemorySegment>(value)) {
            return Status::Invalid("Parquet metadata cache returned an invalid value type");
        }
        return value;
    }

    int32_t batch_size_ = -1;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
    std::map<std::string, std::string> options_;
    std::optional<ReadHints> hints_;
};

}  // namespace paimon::parquet
