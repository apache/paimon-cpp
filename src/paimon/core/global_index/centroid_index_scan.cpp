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

#include <algorithm>
#include <utility>

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "paimon/common/global_index/offset_global_index_reader.h"
#include "paimon/common/global_index/union_global_index_reader.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/global_index/centroid_index_meta.h"
#include "paimon/core/global_index/centroid_router.h"
#include "paimon/core/global_index/global_index_scan_impl.h"
#include "paimon/global_index/global_indexer.h"
#include "paimon/global_index/global_indexer_factory.h"
#include "paimon/predicate/vector_search.h"

namespace paimon {
Status GlobalIndexScanImpl::AddCentroidFile(const std::shared_ptr<IndexFileMeta>& file,
                                            const CentroidKey& key, CentroidGroups* groups) {
    const auto& meta = *file->GetGlobalIndexMeta();
    PAIMON_ASSIGN_OR_RAISE(CentroidIndexMeta descriptor, CentroidIndexMeta::File(*meta.index_meta));
    if (descriptor.row_id_offset + descriptor.row_range_size > std::get<3>(key).Count()) {
        return Status::Invalid("Centroid file range exceeds enclosing index range");
    }
    auto& group = (*groups)[key];
    const auto extras = meta.extra_field_ids.value_or(std::vector<int32_t>{});
    if (!group) {
        group = std::make_shared<CentroidGroup>();
        group->extra_field_ids = extras;
    } else if (group->extra_field_ids != extras) {
        return Status::Invalid("Inconsistent extra fields in centroid group");
    }
    switch (descriptor.role) {
        case CentroidIndexMeta::kRouter: {
            if (group->router || (descriptor.count_or_id == 0) != (file->FileSize() == 0)) {
                return Status::Invalid("Duplicate or invalid centroid router");
            }
            group->router = file;
            group->nlist = descriptor.count_or_id;
            break;
        }
        case CentroidIndexMeta::kShard: {
            if (file->RowCount() <= 0 || !group->shards[descriptor.count_or_id]
                                              .emplace(descriptor.row_id_offset, file)
                                              .second) {
                return Status::Invalid("Empty or duplicate centroid shard");
            }
            break;
        }
        case CentroidIndexMeta::kBitmap: {
            if (std::find(extras.begin(), extras.end(), descriptor.count_or_id) == extras.end()) {
                return Status::Invalid("Undeclared centroid Bitmap field");
            }
            break;
        }
    }
    return Status::OK();
}

Result<std::vector<CentroidIndexFields>> GlobalIndexScanImpl::GetCentroidIndexFields(
    const std::string& field_name) const {
    PAIMON_ASSIGN_OR_RAISE(DataField field, table_schema_->GetField(field_name));
    std::vector<CentroidIndexFields> indexes;
    for (const auto& [key, group] : centroid_groups_) {
        const auto& [field_id, index_type, partition, range] = key;
        if (field_id != field.Id()) {
            continue;
        }
        CentroidIndexFields index{field_name, index_type, {}, partition, range};
        for (int32_t id : group->extra_field_ids) {
            PAIMON_ASSIGN_OR_RAISE(DataField extra, table_schema_->GetField(id));
            index.extra_field_names.push_back(extra.Name());
        }
        indexes.push_back(std::move(index));
    }
    return indexes;
}

Result<std::shared_ptr<GlobalIndexScanImpl::CentroidGroup>> GlobalIndexScanImpl::FindCentroidGroup(
    const CentroidIndexFields& index) const {
    PAIMON_ASSIGN_OR_RAISE(DataField field, table_schema_->GetField(index.field_name));
    auto iter =
        centroid_groups_.find({field.Id(), index.index_type, index.partition, index.row_range});
    if (iter == centroid_groups_.end()) {
        return Status::Invalid("Centroid index group not found in scan snapshot");
    }
    if (!iter->second->extra_field_ids.empty() || !index.extra_field_names.empty()) {
        return Status::NotImplemented("Centroid extra fields are not supported");
    }
    return iter->second;
}

Result<std::vector<int32_t>> GlobalIndexScanImpl::RouteCentroids(const CentroidIndexFields& index,
                                                                 const VectorSearch& search,
                                                                 int32_t nprobe) const {
    if (search.field_name != index.field_name || nprobe <= 0) {
        return Status::Invalid("Invalid centroid query field or probe count");
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CentroidGroup> group, FindCentroidGroup(index));
    if (group->nlist == 0) {
        return std::vector<int32_t>{};
    }
    const CentroidRouter* router;
    {
        std::lock_guard<std::mutex> guard(group->mutex);
        router = group->router_model.get();
    }
    if (!router) {
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<CentroidRouter> loaded,
            CentroidRouter::Create(*index_file_manager_, group->router, index.field_name, pool_));
        std::lock_guard<std::mutex> guard(group->mutex);
        if (!group->router_model) {
            group->router_model = std::move(loaded);
        }
        router = group->router_model.get();
    }
    PAIMON_ASSIGN_OR_RAISE(std::vector<int32_t> centroids,
                           router->FindNearestCentroids(search, nprobe));
    // Empty centroids have a model entry but no shard file.
    std::erase_if(centroids, [&](int32_t id) { return group->shards.count(id) == 0; });
    return centroids;
}

Result<std::shared_ptr<GlobalIndexReader>> GlobalIndexScanImpl::CreateReader(
    const CentroidIndexFields& index, int32_t centroid_id) const {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CentroidGroup> group, FindCentroidGroup(index));
    auto shard = group->shards.find(centroid_id);
    if (shard == group->shards.end()) {
        return Status::Invalid("No populated shard for centroid ", centroid_id);
    }
    {
        std::lock_guard<std::mutex> guard(group->mutex);
        auto cached = group->readers.find(centroid_id);
        if (cached != group->readers.end()) {
            return cached->second;
        }
    }
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<GlobalIndexer> indexer,
                           GlobalIndexerFactory::Get(index.index_type, options_.ToMap()));
    if (!indexer) {
        return Status::Invalid("Unregistered global index type: ", index.index_type);
    }
    PAIMON_ASSIGN_OR_RAISE(DataField field, table_schema_->GetField(index.field_name));
    auto schema = arrow::schema({DataField::ConvertDataFieldToArrowField(field)});
    std::vector<std::shared_ptr<GlobalIndexReader>> readers;
    std::vector<Range> ranges;
    std::vector<std::optional<Range>> search_ranges;
    for (const auto& [offset, file] : shard->second) {
        PAIMON_ASSIGN_OR_RAISE(CentroidIndexMeta descriptor,
                               CentroidIndexMeta::File(*file->GetGlobalIndexMeta()->index_meta));
        GlobalIndexIOMeta io_meta = descriptor.Unwrap(ToGlobalIndexIOMeta(file), pool_.get());
        ArrowSchema exported;
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*schema, &exported));
        ScopeGuard release([&]() { ArrowSchemaRelease(&exported); });
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<GlobalIndexReader> local,
            indexer->CreateReader(&exported, index_file_manager_, {io_meta},
                                  descriptor.row_range_size, std::nullopt, pool_));
        const int64_t start = index.row_range.from + offset;
        const Range range(start, start + (descriptor.row_range_size - 1));
        readers.push_back(
            std::make_shared<OffsetGlobalIndexReader>(std::move(local), range.from, range.to));
        ranges.push_back(range);
        search_ranges.emplace_back(range);
    }
    std::shared_ptr<GlobalIndexReader> reader;
    if (readers.size() == 1) {
        reader = std::move(readers.front());
        if (group->live_rows) {
            reader = std::make_shared<LiveRowGlobalIndexReader>(std::move(reader), ranges.front(),
                                                                group->live_rows);
        }
    } else if (group->live_rows) {
        reader = LiveRowGlobalIndexReader::CreateUnion(std::move(readers), std::move(ranges),
                                                       std::move(search_ranges), executor_,
                                                       group->live_rows);
    } else {
        reader = std::make_shared<UnionGlobalIndexReader>(std::move(readers), std::move(ranges),
                                                          std::move(search_ranges), executor_);
    }
    std::lock_guard<std::mutex> guard(group->mutex);
    return group->readers.try_emplace(centroid_id, std::move(reader)).first->second;
}
}  // namespace paimon
