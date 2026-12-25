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

#include "paimon/core/manifest/index_manifest_file_handler.h"

#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>

#include "fmt/format.h"
#include "paimon/common/utils/linked_hash_map.h"
#include "paimon/core/deletionvectors/deletion_vectors_index_file.h"
#include "paimon/core/global_index/centroid_index_meta.h"
#include "paimon/core/index/hash_index_file.h"
#include "paimon/core/index/index_file_handler.h"
#include "paimon/core/index/index_file_meta.h"
#include "paimon/utils/row_range_index.h"

namespace paimon {

using BucketIdentifier = std::tuple<BinaryRow, int32_t, std::string>;

Result<std::vector<IndexManifestEntry>> IndexManifestFileHandler::BucketedCombiner::Combine(
    const std::vector<IndexManifestEntry>& prev_index_files,
    const std::vector<IndexManifestEntry>& new_index_files) const {
    std::unordered_map<BucketIdentifier, IndexManifestEntry> index_entries;
    for (const auto& entry : prev_index_files) {
        index_entries.insert_or_assign(
            BucketIdentifier(entry.partition, entry.bucket, entry.index_file->IndexType()), entry);
    }

    std::vector<IndexManifestEntry> removed;
    removed.reserve(new_index_files.size());
    std::vector<IndexManifestEntry> added;
    added.reserve(new_index_files.size());

    for (const auto& entry : new_index_files) {
        if (entry.kind == FileKind::Delete()) {
            removed.push_back(entry);
        } else if (entry.kind == FileKind::Add()) {
            added.push_back(entry);
        }
    }

    // The deleted entry is processed first to avoid overwriting a new entry.
    for (const auto& entry : removed) {
        index_entries.erase(
            BucketIdentifier(entry.partition, entry.bucket, entry.index_file->IndexType()));
    }
    for (const auto& entry : added) {
        index_entries.insert_or_assign(
            BucketIdentifier(entry.partition, entry.bucket, entry.index_file->IndexType()), entry);
    }

    std::vector<IndexManifestEntry> result_entries;
    result_entries.reserve(index_entries.size());
    for (const auto& [_, entry] : index_entries) {
        result_entries.push_back(entry);
    }
    return result_entries;
}

namespace {
// Key shared by files of one centroid index generation within a partition, in tuple order:
// bucket ID, index type, primary index field ID, first global row ID, last global row ID
// (inclusive).
using CentroidRange = std::tuple<int32_t, std::string, int32_t, int64_t, int64_t>;

std::optional<CentroidRange> GetCentroidRange(const IndexManifestEntry& entry) {
    const auto& meta = entry.index_file->GetGlobalIndexMeta();
    if (!meta || !CentroidIndexMeta::IsWrapped(meta->index_meta)) {
        return std::nullopt;
    }
    return CentroidRange{entry.bucket, entry.index_file->IndexType(), meta->index_field_id,
                         meta->row_range_start, meta->row_range_end};
}

std::vector<int32_t> OverlapFieldIds(const GlobalIndexMeta& meta) {
    if (CentroidIndexMeta::IsWrapped(meta.index_meta)) {
        return {meta.index_field_id};
    }
    return meta.IndexedFieldIds();
}

Status CheckRetainedRanges(const std::map<std::string, IndexManifestEntry>& retained,
                           const std::vector<IndexManifestEntry>& added, bool file_local) {
    using FieldIds = std::vector<int32_t>;
    std::unordered_map<BinaryRow, std::map<FieldIds, std::vector<Range>>> additions;
    for (const auto& entry : added) {
        const auto& meta = entry.index_file->GetGlobalIndexMeta();
        if (meta && IndexFileHandler::IsPrimaryKeySourceIndex(*entry.index_file) == file_local) {
            additions[entry.partition][OverlapFieldIds(*meta)].emplace_back(meta->row_range_start,
                                                                            meta->row_range_end);
        }
    }
    if (additions.empty()) {
        return Status::OK();
    }

    std::unordered_map<BinaryRow, std::map<FieldIds, RowRangeIndex>> indexes;
    for (const auto& [partition, fields] : additions) {
        for (const auto& [ids, ranges] : fields) {
            PAIMON_ASSIGN_OR_RAISE(RowRangeIndex index, RowRangeIndex::Create(ranges));
            indexes[partition].emplace(ids, std::move(index));
        }
    }
    for (const auto& [name, entry] : retained) {
        const auto& meta = entry.index_file->GetGlobalIndexMeta();
        const auto partition = indexes.find(entry.partition);
        if (!meta || partition == indexes.end() ||
            (file_local && IndexFileHandler::IsPrimaryKeySourceIndex(*entry.index_file))) {
            continue;
        }
        const auto field = partition->second.find(OverlapFieldIds(*meta));
        if (field != partition->second.end() &&
            field->second.Intersects(meta->row_range_start, meta->row_range_end)) {
            return Status::Invalid(fmt::format(
                "Added global index overlaps retained file {} of type {} for field {} in "
                "row range [{}, {}]. Remove the previous file first.",
                name, entry.index_file->IndexType(), meta->index_field_id, meta->row_range_start,
                meta->row_range_end));
        }
    }
    return Status::OK();
}
}  // namespace

Result<std::vector<IndexManifestEntry>> IndexManifestFileHandler::GlobalFileNameCombiner::Combine(
    const std::vector<IndexManifestEntry>& prev_index_files,
    const std::vector<IndexManifestEntry>& new_index_files) const {
    std::map<std::string, IndexManifestEntry> index_entries;
    for (const auto& entry : prev_index_files) {
        index_entries.insert_or_assign(entry.index_file->FileName(), entry);
    }

    std::vector<IndexManifestEntry> removed;
    removed.reserve(new_index_files.size());
    std::vector<IndexManifestEntry> added;
    added.reserve(new_index_files.size());

    for (const auto& entry : new_index_files) {
        if (entry.kind == FileKind::Delete()) {
            removed.push_back(entry);
        } else if (entry.kind == FileKind::Add()) {
            added.push_back(entry);
        }
    }

    // The deleted entry is processed first to avoid overwriting a new entry.
    std::unordered_map<BinaryRow, std::set<CentroidRange>> removed_ranges;
    for (const auto& entry : removed) {
        const auto& name = entry.index_file->FileName();
        auto previous = index_entries.find(name);
        if (previous == index_entries.end()) {
            return Status::Invalid(fmt::format("Global index file {} does not exist.", name));
        }
        const auto& current = previous->second;
        if (!(current.partition == entry.partition) || current.bucket != entry.bucket ||
            !(*current.index_file == *entry.index_file)) {
            return Status::Invalid(fmt::format("Global index file {} metadata has changed.", name));
        }
        if (auto range = GetCentroidRange(current)) {
            removed_ranges[current.partition].insert(*range);
        }
        index_entries.erase(previous);
    }
    if (!removed_ranges.empty()) {
        for (const auto& [name, entry] : index_entries) {
            const auto partition = removed_ranges.find(entry.partition);
            if (partition != removed_ranges.end()) {
                auto range = GetCentroidRange(entry);
                if (range && partition->second.count(*range)) {
                    return Status::Invalid(
                        fmt::format("Cannot partially delete a centroid index generation. File {} "
                                    "still exists.",
                                    name));
                }
            }
        }
    }
    PAIMON_RETURN_NOT_OK(CheckRetainedRanges(index_entries, added, /*file_local=*/false));
    PAIMON_RETURN_NOT_OK(CheckRetainedRanges(index_entries, added, /*file_local=*/true));
    for (const auto& entry : added) {
        index_entries.insert_or_assign(entry.index_file->FileName(), entry);
    }

    std::vector<IndexManifestEntry> result_entries;
    result_entries.reserve(index_entries.size());
    for (const auto& [_, entry] : index_entries) {
        result_entries.push_back(entry);
    }
    return result_entries;
}

namespace {
using DeletionVectorRanges = LinkedHashMap<std::string, DeletionVectorMeta>;

/// The deletion vectors an index file holds, keyed by the data file each covers. Null when the
/// entry holds none.
const DeletionVectorRanges* GetDeletionVectorRanges(const IndexManifestEntry& entry) {
    const std::optional<DeletionVectorRanges>& dv_ranges = entry.index_file->DvRanges();
    return dv_ranges == std::nullopt ? nullptr : &dv_ranges.value();
}
}  // namespace

Result<std::vector<IndexManifestEntry>>
IndexManifestFileHandler::GlobalDeletionVectorCombiner::Combine(
    const std::vector<IndexManifestEntry>& prev_index_files,
    const std::vector<IndexManifestEntry>& new_index_files) const {
    std::map<std::string, IndexManifestEntry> index_entries;
    std::set<std::string> covered_data_files;
    for (const auto& entry : prev_index_files) {
        index_entries.insert_or_assign(entry.index_file->FileName(), entry);
        const DeletionVectorRanges* dv_ranges = GetDeletionVectorRanges(entry);
        if (dv_ranges == nullptr) {
            continue;
        }
        for (const auto& [data_file, _] : *dv_ranges) {
            covered_data_files.insert(data_file);
        }
    }

    std::vector<const IndexManifestEntry*> removed;
    std::vector<const IndexManifestEntry*> added;
    for (const auto& entry : new_index_files) {
        if (entry.kind == FileKind::Delete()) {
            removed.push_back(&entry);
        } else if (entry.kind == FileKind::Add()) {
            added.push_back(&entry);
        }
    }

    // The deleted entry is processed first, so that an index file taking over the data files of
    // the one it replaces is not rejected as a second vector for them. Paimon Java's
    // GlobalCombiner is order sensitive here; its two sibling combiners are not.
    for (const IndexManifestEntry* entry : removed) {
        const std::string& file_name = entry->index_file->FileName();
        if (index_entries.erase(file_name) == 0) {
            return Status::Invalid(fmt::format(
                "Trying to delete deletion vector index file {} which does not exist.", file_name));
        }
        const DeletionVectorRanges* dv_ranges = GetDeletionVectorRanges(*entry);
        if (dv_ranges == nullptr) {
            continue;
        }
        for (const auto& [data_file, _] : *dv_ranges) {
            if (covered_data_files.erase(data_file) == 0) {
                return Status::Invalid(
                    fmt::format("Trying to delete the deletion vector of data file {}, which does "
                                "not exist.",
                                data_file));
            }
        }
    }
    for (const IndexManifestEntry* entry : added) {
        const std::string& file_name = entry->index_file->FileName();
        if (index_entries.find(file_name) != index_entries.end()) {
            return Status::Invalid(fmt::format(
                "Trying to add deletion vector index file {} which is already added.", file_name));
        }
        const DeletionVectorRanges* dv_ranges = GetDeletionVectorRanges(*entry);
        if (dv_ranges != nullptr) {
            for (const auto& [data_file, _] : *dv_ranges) {
                if (!covered_data_files.insert(data_file).second) {
                    return Status::Invalid(fmt::format(
                        "Trying to add a second deletion vector for data file {}.", data_file));
                }
            }
        }
        index_entries.insert_or_assign(file_name, *entry);
    }

    std::vector<IndexManifestEntry> result_entries;
    result_entries.reserve(index_entries.size());
    for (const auto& [_, entry] : index_entries) {
        result_entries.push_back(entry);
    }
    return result_entries;
}

Result<std::string> IndexManifestFileHandler::Write(
    const std::optional<std::string>& previous_index_manifest,
    const std::vector<IndexManifestEntry>& new_index_entries, BucketMode bucket_mode,
    IndexManifestFile* index_manifest_file) {
    std::vector<IndexManifestEntry> entries;
    if (previous_index_manifest != std::nullopt) {
        PAIMON_RETURN_NOT_OK(index_manifest_file->Read(previous_index_manifest.value(),
                                                       /*filter=*/nullptr,
                                                       /*file_size=*/std::nullopt, &entries));
    }
    for (const auto& entry : entries) {
        if (!(entry.kind == FileKind::Add())) {
            return Status::Invalid("Invalid entry, file kind is not add.");
        }
    }
    std::map<std::string, std::vector<IndexManifestEntry>> previous = SeparateIndexEntries(entries);
    std::map<std::string, std::vector<IndexManifestEntry>> current =
        SeparateIndexEntries(new_index_entries);

    std::set<std::string> index_types;
    for (const auto& [index_type, _] : previous) {
        index_types.insert(index_type);
    }
    for (const auto& [index_type, _] : current) {
        index_types.insert(index_type);
    }

    std::vector<IndexManifestEntry> index_entries;
    index_entries.reserve(previous.size() + current.size());
    for (const auto& index_type : index_types) {
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<IndexManifestFileHandler::IndexManifestFileCombiner> combiner,
            GetIndexManifestFileCombine(index_type, bucket_mode));
        std::vector<IndexManifestEntry> typed_previous_entries = previous[index_type];
        std::vector<IndexManifestEntry> typed_current_entries = current[index_type];
        PAIMON_ASSIGN_OR_RAISE(std::vector<IndexManifestEntry> combined_entries,
                               combiner->Combine(typed_previous_entries, typed_current_entries));

        index_entries.insert(index_entries.end(), combined_entries.begin(), combined_entries.end());
    }

    std::pair<std::string, int64_t> file_path_and_length;
    PAIMON_ASSIGN_OR_RAISE(file_path_and_length,
                           index_manifest_file->WriteWithoutRolling(index_entries));
    return file_path_and_length.first;
}

std::map<std::string, std::vector<IndexManifestEntry>>
IndexManifestFileHandler::SeparateIndexEntries(
    const std::vector<IndexManifestEntry>& index_entries) {
    std::map<std::string, std::vector<IndexManifestEntry>> result;
    for (const auto& index_entry : index_entries) {
        std::string index_type = index_entry.index_file->IndexType();
        result[index_type].push_back(index_entry);
    }
    return result;
}

Result<std::unique_ptr<IndexManifestFileHandler::IndexManifestFileCombiner>>
IndexManifestFileHandler::GetIndexManifestFileCombine(const std::string& index_type,
                                                      BucketMode bucket_mode) {
    if (index_type != DeletionVectorsIndexFile::DELETION_VECTORS_INDEX &&
        index_type != HashIndexFile::HASH_INDEX) {
        return std::make_unique<GlobalFileNameCombiner>();
    }
    // A dynamic bucket primary key table also has bucket=-1, but keeps one deletion vector index
    // per (partition, bucket), so it uses the bucketed combiner. Only BUCKET_UNAWARE merges
    // deletion vector index entries by index file name, using data file names to reject a data
    // file covered by more than one deletion vector.
    if (index_type == DeletionVectorsIndexFile::DELETION_VECTORS_INDEX &&
        bucket_mode == BucketMode::BUCKET_UNAWARE) {
        return std::make_unique<GlobalDeletionVectorCombiner>();
    }
    return std::make_unique<BucketedCombiner>();
}

}  // namespace paimon
