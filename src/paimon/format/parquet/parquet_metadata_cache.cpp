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

#include "paimon/format/parquet/parquet_metadata_cache.h"

#include <cstdint>
#include <type_traits>
#include <vector>

#include "paimon/common/io/cache/cache_key.h"
#include "paimon/common/utils/arrow/arrow_input_stream_adapter.h"
#include "paimon/format/parquet/parquet_format_defs.h"
#include "parquet/file_reader.h"

namespace paimon::parquet {

namespace {

// Negative lengths distinguish metadata entries from byte ranges. The position is
// the row-group ordinal for indexes and -1 for the footer.
enum class MetadataKind : int32_t { FOOTER = -1, COLUMN_INDEX = -2, OFFSET_INDEX = -3 };

template <typename T>
using RowGroupIndexes = std::vector<std::shared_ptr<T>>;

int64_t EstimateSizeBytes(const ::parquet::FileMetaData& footer) {
    return sizeof(::parquet::FileMetaData) + footer.size();
}

int64_t EstimateSizeBytes(const ::parquet::ColumnIndex& index) {
    // The concrete index owns the encoded bounds, decoded min/max and per-page vectors.
    int64_t bytes = sizeof(::parquet::ColumnIndex) + sizeof(index.null_pages()) +
                    sizeof(index.non_null_page_indices()) + sizeof(index.null_counts()) +
                    sizeof(index.definition_level_histograms()) +
                    sizeof(index.repetition_level_histograms()) +
                    2 * sizeof(std::vector<::parquet::ByteArray>);
    bytes += (index.null_pages().capacity() + 7) / 8;
    for (const auto* values : {&index.encoded_min_values(), &index.encoded_max_values()}) {
        bytes += sizeof(*values) + values->capacity() * sizeof(std::string);
        for (const auto& value : *values) {
            bytes += value.size();
        }
    }
    bytes += index.null_pages().size() * 2 * sizeof(::parquet::ByteArray);
    bytes += index.non_null_page_indices().capacity() * sizeof(int32_t);
    if (index.has_null_counts()) {
        bytes += index.null_counts().capacity() * sizeof(int64_t);
    }
    if (index.has_definition_level_histograms()) {
        bytes += index.definition_level_histograms().capacity() * sizeof(int64_t);
    }
    if (index.has_repetition_level_histograms()) {
        bytes += index.repetition_level_histograms().capacity() * sizeof(int64_t);
    }
    return bytes;
}

int64_t EstimateSizeBytes(const ::parquet::OffsetIndex& index) {
    return sizeof(::parquet::OffsetIndex) + sizeof(index.page_locations()) +
           sizeof(index.unencoded_byte_array_data_bytes()) +
           index.page_locations().capacity() * sizeof(::parquet::PageLocation) +
           index.unencoded_byte_array_data_bytes().capacity() * sizeof(int64_t);
}

template <typename T>
int64_t EstimateSizeBytes(const RowGroupIndexes<T>& indexes) {
    int64_t bytes = sizeof(indexes) + indexes.capacity() * sizeof(std::shared_ptr<T>);
    for (const auto& index : indexes) {
        if (index) {
            bytes += EstimateSizeBytes(*index);
        }
    }
    return bytes;
}

template <typename T, typename Loader>
Result<std::shared_ptr<T>> GetOrLoad(Cache* cache, const std::string& uri, int32_t row_group_index,
                                     MetadataKind kind, const Loader& load) {
    auto key = CacheKey::ForKind(uri, row_group_index, static_cast<int32_t>(kind),
                                 CacheKind::DATA_FILE_FOOTER);
    auto supplier = [&](const std::shared_ptr<CacheKey>&) -> Result<std::shared_ptr<CacheValue>> {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<T> object, load());
        if (!object) {
            return Status::Invalid("Missing Parquet metadata at a declared location");
        }
        const int64_t overhead_bytes =
            sizeof(PositionCacheKey) + uri.size() + 1 + sizeof(ObjectCacheValue<T>);
        return std::make_shared<ObjectCacheValue<T>>(object, CacheCallback(),
                                                     overhead_bytes + EstimateSizeBytes(*object));
    };
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CacheValue> value, cache->Get(key, supplier));
    auto object = CacheValue::Get<T>(value);
    if (!object) {
        return Status::Invalid("Parquet metadata cache returned an invalid value type");
    }
    return object;
}

template <typename T>
bool HasIndex(const ::parquet::RowGroupMetaData& row_group, int32_t col) {
    auto chunk = row_group.ColumnChunk(col);
    if constexpr (std::is_same_v<T, ::parquet::ColumnIndex>) {
        return chunk->GetColumnIndexLocation().has_value();
    } else {
        return chunk->GetOffsetIndexLocation().has_value();
    }
}

template <typename T>
std::shared_ptr<T> ReadIndex(::parquet::RowGroupPageIndexReader* reader, int32_t col) {
    if constexpr (std::is_same_v<T, ::parquet::ColumnIndex>) {
        return reader->GetColumnIndex(col);
    } else {
        return reader->GetOffsetIndex(col);
    }
}

template <typename T, typename Loader>
Result<std::shared_ptr<const RowGroupIndexes<T>>> GetOrLoadIndexes(
    Cache* cache, const std::string& uri, int32_t row_group_index,
    const ::parquet::RowGroupMetaData& row_group, const Loader& load_reader) {
    constexpr bool is_column = std::is_same_v<T, ::parquet::ColumnIndex>;
    constexpr auto kind = is_column ? MetadataKind::COLUMN_INDEX : MetadataKind::OFFSET_INDEX;
    auto load = [&]() -> Result<std::shared_ptr<const RowGroupIndexes<T>>> {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<::parquet::RowGroupPageIndexReader> reader,
                               load_reader());
        if (!reader) {
            return Status::Invalid("Missing Parquet page index reader");
        }
        // Preserve physical leaf ordinals, including null slots for missing indexes.
        try {
            auto indexes = std::make_shared<RowGroupIndexes<T>>(row_group.num_columns());
            for (int32_t col = 0; col < row_group.num_columns(); ++col) {
                auto& index = (*indexes)[col];
                index = ReadIndex<T>(reader.get(), col);
                if (!index && HasIndex<T>(row_group, col)) {
                    return Status::Invalid("Missing Parquet page index at a declared location");
                }
            }
            return indexes;
        }
        PAIMON_PARQUET_CATCH_AND_RETURN_STATUS("Loading Parquet row group indexes")
    };
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<const RowGroupIndexes<T>> indexes,
        GetOrLoad<const RowGroupIndexes<T>>(cache, uri, row_group_index, kind, load));
    if (indexes->size() != static_cast<size_t>(row_group.num_columns())) {
        return Status::Invalid("Cached Parquet page index count does not match the row group");
    }
    return indexes;
}

// A read stage reuses each successfully loaded index group, even if it exceeds the LRU budget.
// The shared cache owns only the parsed vectors, never Arrow's reader or its input buffers.
class SharedIndexReader final : public ::parquet::RowGroupPageIndexReader {
 public:
    SharedIndexReader(std::shared_ptr<Cache> cache, std::string uri,
                      std::shared_ptr<::parquet::PageIndexReader> reader, int32_t row_group_index,
                      std::unique_ptr<::parquet::RowGroupMetaData> row_group)
        : cache_(std::move(cache)),
          uri_(std::move(uri)),
          reader_(std::move(reader)),
          row_group_index_(row_group_index),
          row_group_(std::move(row_group)) {}

    std::shared_ptr<::parquet::ColumnIndex> GetColumnIndex(int32_t i) override {
        return Read(i, &column_indexes_, &column_fallback_);
    }

    std::shared_ptr<::parquet::OffsetIndex> GetOffsetIndex(int32_t i) override {
        return Read(i, &offset_indexes_, &offset_fallback_);
    }

 private:
    template <typename T>
    std::shared_ptr<T> Read(int32_t i, std::shared_ptr<const RowGroupIndexes<T>>* indexes,
                            std::shared_ptr<::parquet::RowGroupPageIndexReader>* fallback) {
        if (i < 0 || i >= row_group_->num_columns()) {
            return nullptr;
        }
        if (!*indexes) {
            if (!HasIndex<T>(*row_group_, i)) {
                return nullptr;
            }
            // Retry the cache for each leaf, reusing Arrow's buffer for both loads and fallback.
            auto load_reader =
                [&]() -> Result<std::shared_ptr<::parquet::RowGroupPageIndexReader>> {
                if (!*fallback) {
                    *fallback = reader_->RowGroup(row_group_index_);
                }
                return *fallback;
            };
            auto result =
                GetOrLoadIndexes<T>(cache_.get(), uri_, row_group_index_, *row_group_, load_reader);
            if (!result.ok()) {
                auto reader = load_reader().value_or(nullptr);
                return reader ? ReadIndex<T>(reader.get(), i) : nullptr;
            }
            *indexes = std::move(result).value();
            fallback->reset();
        }
        return (**indexes)[i];
    }

    std::shared_ptr<Cache> cache_;
    std::string uri_;
    std::shared_ptr<::parquet::PageIndexReader> reader_;
    int32_t row_group_index_;
    std::unique_ptr<::parquet::RowGroupMetaData> row_group_;
    std::shared_ptr<const RowGroupIndexes<::parquet::ColumnIndex>> column_indexes_;
    std::shared_ptr<const RowGroupIndexes<::parquet::OffsetIndex>> offset_indexes_;
    std::shared_ptr<::parquet::RowGroupPageIndexReader> column_fallback_;
    std::shared_ptr<::parquet::RowGroupPageIndexReader> offset_fallback_;
};

}  // namespace

Result<std::shared_ptr<::parquet::FileMetaData>> ParquetMetadataCache::GetOrLoadFooter(
    const std::function<Result<std::shared_ptr<::parquet::FileMetaData>>()>& load,
    const std::shared_ptr<arrow::MemoryPool>& pool) const {
    // FileMetaData copies ReaderProperties, including its raw pool pointer. Keep the loading
    // pool alive until the last reader releases the footer, even after cache eviction.
    struct FooterWithPool {
        std::shared_ptr<arrow::MemoryPool> pool;
        std::shared_ptr<::parquet::FileMetaData> footer;
    };
    auto load_footer = [&]() -> Result<std::shared_ptr<::parquet::FileMetaData>> {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<::parquet::FileMetaData> footer, load());
        auto owner = std::make_shared<FooterWithPool>(FooterWithPool{pool, std::move(footer)});
        return std::shared_ptr<::parquet::FileMetaData>(owner, owner->footer.get());
    };
    return GetOrLoad<::parquet::FileMetaData>(cache_.get(), uri_, /*row_group_index=*/-1,
                                              MetadataKind::FOOTER, load_footer);
}

std::shared_ptr<::parquet::RowGroupPageIndexReader> ParquetMetadataCache::CreateRowGroupReader(
    std::shared_ptr<::parquet::PageIndexReader> reader, int32_t row_group_index,
    std::unique_ptr<::parquet::RowGroupMetaData> row_group) const {
    return std::make_shared<SharedIndexReader>(cache_, uri_, std::move(reader), row_group_index,
                                               std::move(row_group));
}

Status ParquetMetadataCache::Preload(const CachedReaderBuilder::InputStreamSupplier& input_supplier,
                                     const ::parquet::ReaderProperties& properties,
                                     const std::shared_ptr<arrow::MemoryPool>& pool) const {
    std::unique_ptr<::parquet::ParquetFileReader> file;
    auto ensure_open = [&](const std::shared_ptr<::parquet::FileMetaData>& metadata) -> Status {
        if (!file) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input, input_supplier(uri_));
            if (!input) {
                return Status::Invalid("Parquet input supplier returned nullptr");
            }
            auto length = input->Length();
            if (!length.ok()) {
                [[maybe_unused]] auto close_status = input->Close();
                return length.status();
            }
            auto stream = std::make_shared<ArrowInputStreamAdapter>(input, length.value(), pool);
            file = ::parquet::ParquetFileReader::Open(std::move(stream), properties, metadata);
        }
        return Status::OK();
    };
    auto load_footer = [&]() -> Result<std::shared_ptr<::parquet::FileMetaData>> {
        PAIMON_RETURN_NOT_OK(ensure_open(nullptr));
        return file->metadata();
    };
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<::parquet::FileMetaData> footer,
                           GetOrLoadFooter(load_footer, pool));
    for (int32_t rg = 0; rg < footer->num_row_groups(); ++rg) {
        auto row_group = footer->RowGroup(rg);
        auto ranges =
            ::parquet::PageIndexReader::DeterminePageIndexRangesInRowGroup(*row_group, {});
        std::shared_ptr<::parquet::RowGroupPageIndexReader> reader;
        auto load_reader = [&]() -> Result<std::shared_ptr<::parquet::RowGroupPageIndexReader>> {
            if (!reader) {
                PAIMON_RETURN_NOT_OK(ensure_open(footer));
                auto indexes = file->GetPageIndexReader();
                if (indexes) {
                    reader = indexes->RowGroup(rg);
                }
            }
            return reader;
        };
        if (ranges.column_index) {
            PAIMON_RETURN_NOT_OK(GetOrLoadIndexes<::parquet::ColumnIndex>(cache_.get(), uri_, rg,
                                                                          *row_group, load_reader));
        }
        if (ranges.offset_index) {
            PAIMON_RETURN_NOT_OK(GetOrLoadIndexes<::parquet::OffsetIndex>(cache_.get(), uri_, rg,
                                                                          *row_group, load_reader));
        }
    }
    return Status::OK();
}

}  // namespace paimon::parquet
