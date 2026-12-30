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
#include <functional>
#include <memory>
#include <string>
#include <utility>

#include "arrow/memory_pool.h"
#include "paimon/cache/cache.h"
#include "paimon/format/cached_reader_builder.h"
#include "parquet/metadata.h"
#include "parquet/page_index.h"
#include "parquet/properties.h"

namespace paimon::parquet {

/// Keys refer to immutable objects in one file. Only the current reader owns its stream.
class ParquetMetadataCache {
 public:
    ParquetMetadataCache(std::shared_ptr<Cache> cache, std::string uri)
        : cache_(std::move(cache)), uri_(std::move(uri)) {}

    Result<std::shared_ptr<::parquet::FileMetaData>> GetOrLoadFooter(
        const std::function<Result<std::shared_ptr<::parquet::FileMetaData>>()>& load,
        const std::shared_ptr<arrow::MemoryPool>& pool) const;

    Status Preload(const CachedReaderBuilder::InputStreamSupplier& input_supplier,
                   const ::parquet::ReaderProperties& properties,
                   const std::shared_ptr<arrow::MemoryPool>& pool) const;

    std::shared_ptr<::parquet::RowGroupPageIndexReader> CreateRowGroupReader(
        std::shared_ptr<::parquet::PageIndexReader> reader, int32_t row_group_index,
        std::unique_ptr<::parquet::RowGroupMetaData> row_group) const;

 private:
    std::shared_ptr<Cache> cache_;
    std::string uri_;
};

}  // namespace paimon::parquet
