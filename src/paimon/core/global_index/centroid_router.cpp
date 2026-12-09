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

#include "paimon/core/global_index/centroid_router.h"

#include <algorithm>
#include <array>
#include <limits>
#include <map>
#include <string_view>
#include <utility>

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/math.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/global_index/centroid_index_meta.h"
#include "paimon/core/global_index/global_index_file_manager.h"
#include "paimon/core/index/index_file_meta.h"
#include "paimon/predicate/vector_search.h"
#include "paimon/realtime/index/realtime_index.h"
#include "paimon/realtime/index/realtime_index_factory.h"
#include "paimon/realtime/index/realtime_index_reader.h"

namespace paimon {
namespace {

Status ReadExactly(int64_t size, InputStream* stream, char* data) {
    PAIMON_ASSIGN_OR_RAISE(int64_t bytes_read, stream->Read(data, size));
    if (bytes_read != size) {
        return Status::Invalid("Expected ", size, " bytes from centroid router, read ", bytes_read);
    }
    return Status::OK();
}

// Read centers in bounded batches. IDs are their positions in the model.
Status InsertCenters(int32_t dimension, int32_t count, const std::shared_ptr<arrow::Schema>& schema,
                     InputStream* stream, RealtimeIndex* index, arrow::MemoryPool* pool) {
    constexpr int64_t kBatchFloats = 256 * 1024;
    const int64_t batch_rows = std::max<int64_t>(1, kBatchFloats / dimension);
    for (int64_t first = 0; first < count; first += batch_rows) {
        const int64_t rows = std::min<int64_t>(count - first, batch_rows);
        std::vector<float> centers(rows * dimension);
        PAIMON_RETURN_NOT_OK(ReadExactly(centers.size() * sizeof(float), stream,
                                         reinterpret_cast<char*>(centers.data())));
        if constexpr (SystemByteOrder() == ByteOrder::PAIMON_BIG_ENDIAN) {
            for (float& value : centers) {
                value = FromLittleEndian(value);
            }
        }
        arrow::Int64Builder ids(pool);
        auto values = std::make_shared<arrow::FloatBuilder>(pool);
        arrow::ListBuilder vectors(pool, values);
        PAIMON_RETURN_NOT_OK_FROM_ARROW(ids.Reserve(rows));
        PAIMON_RETURN_NOT_OK_FROM_ARROW(vectors.Reserve(rows));
        PAIMON_RETURN_NOT_OK_FROM_ARROW(values->Reserve(centers.size()));
        for (int64_t row = 0; row < rows; ++row) {
            ids.UnsafeAppend(first + row);
            PAIMON_RETURN_NOT_OK_FROM_ARROW(vectors.Append());
            PAIMON_RETURN_NOT_OK_FROM_ARROW(
                values->AppendValues(centers.data() + row * dimension, dimension));
        }
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> id_array, ids.Finish());
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> vector_array,
                                          vectors.Finish());
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            std::shared_ptr<arrow::StructArray> batch,
            arrow::StructArray::Make({id_array, vector_array}, schema->fields()));
        ArrowArray exported;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*batch, &exported));
        ScopeGuard release([&]() { ArrowArrayRelease(&exported); });
        PAIMON_RETURN_NOT_OK(index->AddBatch(&exported));
    }
    return Status::OK();
}

}  // namespace

Result<std::unique_ptr<CentroidRouter>> CentroidRouter::Create(
    const GlobalIndexFileManager& files, const std::shared_ptr<IndexFileMeta>& file,
    const std::string& field_name, const std::shared_ptr<MemoryPool>& pool) {
    PAIMON_ASSIGN_OR_RAISE(CentroidIndexMeta descriptor,
                           CentroidIndexMeta::File(*file->GetGlobalIndexMeta()->index_meta));
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<InputStream> stream,
                           files.GetInputStream(files.ToPath(file)));
    PAIMON_ASSIGN_OR_RAISE(int64_t size, stream->Length());
    std::array<char, kRouterMagic.size()> magic;
    HeaderFields header;
    if (size < kHeaderSize || size != file->FileSize() ||
        size > std::numeric_limits<int32_t>::max()) {
        return Status::Invalid("Invalid centroid router file size");
    }
    PAIMON_RETURN_NOT_OK(ReadExactly(magic.size(), stream.get(), magic.data()));
    PAIMON_RETURN_NOT_OK(
        ReadExactly(sizeof(header), stream.get(), reinterpret_cast<char*>(header.data())));
    const uint32_t dimension = FromLittleEndian(header[0]);
    const uint32_t count = FromLittleEndian(header[1]);
    const uint32_t metric = FromLittleEndian(header[2]);
    const int64_t body_size = size - kHeaderSize;
    if (std::string_view(magic.data(), magic.size()) != kRouterMagic || dimension == 0 ||
        count != static_cast<uint32_t>(descriptor.count_or_id) || metric >= kMetrics.size() ||
        body_size % sizeof(float) != 0 ||
        static_cast<uint64_t>(count) * dimension != body_size / sizeof(float)) {
        return Status::Invalid("Invalid centroid router header or payload size");
    }
    if (descriptor.payload != kMetrics[metric]) {
        return Status::Invalid("Router metric differs from manifest");
    }
    const std::string prefix = "realtime.index.lumina." + field_name + ".";
    std::map<std::string, std::string> options = {
        {prefix + "index.type", "bruteforce"},
        {prefix + "encoding.type", "rawf32"},
        {prefix + "index.dimension", std::to_string(dimension)},
        {prefix + "distance.metric", kMetrics[metric]},
        {prefix + "bruteforce.streamer.capacity", std::to_string(count)}};
    // TODO(xinyu.lxy): The router reuses RealtimeIndex and stores centroid IDs in _REALTIME_OFFSET.
    // Consider a vector search interface that accepts centroid IDs directly.
    auto schema =
        arrow::schema({arrow::field(SpecialFields::RealtimeOffset().Name(), arrow::int64(), false),
                       arrow::field(field_name, arrow::list(arrow::float32()))});
    ArrowSchema exported;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*schema, &exported));
    ScopeGuard release([&]() { ArrowSchemaRelease(&exported); });
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<RealtimeIndex> index,
                           RealtimeIndexFactory::Get("lumina", &exported, options, pool));
    auto arrow_pool = GetArrowPool(pool);
    PAIMON_RETURN_NOT_OK(
        InsertCenters(dimension, count, schema, stream.get(), index.get(), arrow_pool.get()));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<RealtimeIndexReader> reader,
                           index->CreateReader(OffsetRange(0, count), pool));
    return std::unique_ptr<CentroidRouter>(new CentroidRouter(count, std::move(reader)));
}

CentroidRouter::CentroidRouter(int32_t nlist, std::shared_ptr<RealtimeIndexReader> reader)
    : nlist_(nlist), reader_(std::move(reader)) {}

Result<std::vector<int32_t>> CentroidRouter::FindNearestCentroids(const VectorSearch& search,
                                                                  int32_t nprobe) const {
    auto probe = std::make_shared<VectorSearch>(
        search.field_name, std::min(nprobe, nlist_), search.query, /*pre_filter=*/nullptr,
        /*predicate=*/nullptr, search.distance_type, std::map<std::string, std::string>{});
    probe->pool = search.pool;
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<ScoredRealtimeIndexResult> hits,
                           reader_->VisitVectorSearch(probe));
    if (!hits) {
        return Status::Invalid("Lumina returned no centroid search result");
    }
    const auto& ids = hits->GetRowPositions();
    std::vector<int32_t> centroids;
    for (auto iter = ids.Begin(); iter != ids.End(); ++iter) {
        centroids.push_back(static_cast<int32_t>(*iter));
    }
    return centroids;
}
}  // namespace paimon
