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
#include <optional>
#include <vector>

#include "paimon/common/io/cache/cache_key.h"
#include "paimon/common/utils/arrow/arrow_input_stream_adapter.h"
#include "parquet/file_reader.h"

namespace paimon::parquet {

namespace {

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

template <typename T, typename Loader>
Result<std::shared_ptr<T>> GetOrLoad(Cache* cache, const std::string& uri,
                                     const ::parquet::IndexLocation& location, const Loader& load) {
    auto key =
        CacheKey::ForKind(uri, location.offset, location.length, CacheKind::DATA_FILE_FOOTER);
    auto supplier = [&](const std::shared_ptr<CacheKey>&) -> Result<std::shared_ptr<CacheValue>> {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<T> object, load());
        if (!object) {
            return Status::Invalid("Missing Parquet metadata at a declared location");
        }
        // The LRU charges only the value, but every position key owns a copy of the URI.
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

// Arrow's row-group reader borrows the file stream and read settings. Only the
// parsed indexes returned by it may be shared across independent readers.
class SharedIndexReader final : public ::parquet::RowGroupPageIndexReader {
 public:
    SharedIndexReader(std::shared_ptr<Cache> cache, std::string uri,
                      std::shared_ptr<::parquet::RowGroupPageIndexReader> reader,
                      std::unique_ptr<::parquet::RowGroupMetaData> row_group)
        : cache_(std::move(cache)),
          uri_(std::move(uri)),
          reader_(std::move(reader)),
          row_group_(std::move(row_group)) {}

    std::shared_ptr<::parquet::ColumnIndex> GetColumnIndex(int32_t i) override {
        return Read<::parquet::ColumnIndex>(row_group_->ColumnChunk(i)->GetColumnIndexLocation(),
                                            [&]() { return reader_->GetColumnIndex(i); });
    }

    std::shared_ptr<::parquet::OffsetIndex> GetOffsetIndex(int32_t i) override {
        return Read<::parquet::OffsetIndex>(row_group_->ColumnChunk(i)->GetOffsetIndexLocation(),
                                            [&]() { return reader_->GetOffsetIndex(i); });
    }

 private:
    template <typename T, typename Loader>
    std::shared_ptr<T> Read(const std::optional<::parquet::IndexLocation>& location,
                            const Loader& load) {
        if (!location) {
            return nullptr;
        }
        auto index = GetOrLoad<T>(cache_.get(), uri_, *location,
                                  [&]() -> Result<std::shared_ptr<T>> { return load(); });
        // Arrow's interface has no Status channel. Fall back to the original reader
        // on cache errors, preserving Arrow's normal handling of storage errors.
        return index.ok() ? std::move(index).value() : load();
    }

    std::shared_ptr<Cache> cache_;
    std::string uri_;
    std::shared_ptr<::parquet::RowGroupPageIndexReader> reader_;
    std::unique_ptr<::parquet::RowGroupMetaData> row_group_;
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
    return GetOrLoad<::parquet::FileMetaData>(cache_.get(), uri_, {/*offset=*/-1, /*length=*/-1},
                                              load_footer);
}

std::shared_ptr<::parquet::RowGroupPageIndexReader> ParquetMetadataCache::Wrap(
    std::shared_ptr<::parquet::RowGroupPageIndexReader> reader,
    std::unique_ptr<::parquet::RowGroupMetaData> row_group) const {
    return std::make_shared<SharedIndexReader>(cache_, uri_, std::move(reader),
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
        // Reuse Arrow's coalesced index buffers for all physical leaves in this group.
        std::shared_ptr<::parquet::RowGroupPageIndexReader> reader;
        auto ensure_reader = [&]() -> Status {
            if (!reader) {
                PAIMON_RETURN_NOT_OK(ensure_open(footer));
                auto indexes = file->GetPageIndexReader();
                if (indexes) {
                    reader = indexes->RowGroup(rg);
                }
                if (!reader) {
                    return Status::Invalid("Missing Parquet page index reader");
                }
            }
            return Status::OK();
        };
        for (int32_t col = 0; col < row_group->num_columns(); ++col) {
            auto chunk = row_group->ColumnChunk(col);
            if (auto location = chunk->GetColumnIndexLocation()) {
                auto load = [&]() -> Result<std::shared_ptr<::parquet::ColumnIndex>> {
                    PAIMON_RETURN_NOT_OK(ensure_reader());
                    return reader->GetColumnIndex(col);
                };
                PAIMON_RETURN_NOT_OK(
                    GetOrLoad<::parquet::ColumnIndex>(cache_.get(), uri_, *location, load));
            }
            if (auto location = chunk->GetOffsetIndexLocation()) {
                auto load = [&]() -> Result<std::shared_ptr<::parquet::OffsetIndex>> {
                    PAIMON_RETURN_NOT_OK(ensure_reader());
                    return reader->GetOffsetIndex(col);
                };
                PAIMON_RETURN_NOT_OK(
                    GetOrLoad<::parquet::OffsetIndex>(cache_.get(), uri_, *location, load));
            }
        }
    }
    return Status::OK();
}

}  // namespace paimon::parquet
