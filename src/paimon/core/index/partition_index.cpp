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

#include "paimon/core/index/partition_index.h"

#include <cinttypes>
#include <random>
#include <utility>

#include "fmt/format.h"
#include "paimon/core/core_options.h"
#include "paimon/core/index/hash_index_file.h"
#include "paimon/defs.h"
#include "paimon/logging.h"

namespace paimon {

PartitionIndex::PartitionIndex(std::unordered_map<int32_t, int16_t> hash_to_bucket,
                               std::map<int32_t, int64_t> bucket_information,
                               int64_t target_bucket_row_number)
    : hash_to_bucket_(std::move(hash_to_bucket)),
      non_full_bucket_information_(std::move(bucket_information)),
      target_bucket_row_number_(target_bucket_row_number) {
    bucket_ids_.reserve(non_full_bucket_information_.size());
    for (const auto& [bucket, _] : non_full_bucket_information_) {
        if (total_bucket_set_.insert(bucket).second) {
            bucket_ids_.push_back(bucket);
        }
    }
}

Result<int32_t> PartitionIndex::Assign(int32_t hash,
                                       const std::function<bool(int32_t)>& bucket_filter,
                                       int32_t max_buckets) {
    PAIMON_RETURN_NOT_OK(ValidateMaxBuckets(max_buckets));
    accessed_ = true;

    // 1. Reuse the assigned bucket if this key hash has appeared before.
    auto hash_iter = hash_to_bucket_.find(hash);
    if (hash_iter != hash_to_bucket_.end()) {
        return static_cast<int32_t>(hash_iter->second);
    }

    // 2. Find an existing bucket below the target row count.
    for (auto iter = non_full_bucket_information_.begin();
         iter != non_full_bucket_information_.end();) {
        int32_t bucket = iter->first;
        int64_t hash_count = iter->second;
        if (hash_count < target_bucket_row_number_) {
            PAIMON_ASSIGN_OR_RAISE(int16_t bucket_short, ToBucketShort(bucket));
            iter->second = hash_count + 1;
            hash_to_bucket_.emplace(hash, bucket_short);
            return bucket;
        }
        iter = non_full_bucket_information_.erase(iter);
    }

    const int32_t global_max_bucket_id =
        (max_buckets == -1 ? CoreOptions::MAX_DYNAMIC_BUCKETS : max_buckets) - 1;
    if (!bucket_upper_bound_reached_) {
        // 3. Allocate a new bucket owned by this assigner.
        for (int32_t i = 0; i <= global_max_bucket_id; ++i) {
            if (bucket_filter(i) && total_bucket_set_.count(i) == 0) {
                PAIMON_ASSIGN_OR_RAISE(int16_t bucket_short, ToBucketShort(i));
                non_full_bucket_information_.emplace(i, 1L);
                total_bucket_set_.insert(i);
                bucket_ids_.push_back(i);
                hash_to_bucket_.emplace(hash, bucket_short);
                return i;
            }
        }
        if (max_buckets == -1) {
            return Status::Invalid(
                fmt::format("Too many buckets {}, you should increase target bucket row number {}.",
                            global_max_bucket_id, target_bucket_row_number_));
        }
        bucket_upper_bound_reached_ = true;
    }

    // 4. Exceed buckets upper bound: spread across existing buckets owned by this assigner.
    if (bucket_ids_.empty()) {
        return Status::Invalid(fmt::format(
            "Cannot assign a bucket: the bucket filter rejected all buckets under the max buckets "
            "number {}. Check '{}' is greater than the assigner slot (assign_id % num_assigners).",
            max_buckets, Options::DYNAMIC_BUCKET_MAX_BUCKETS));
    }
    thread_local std::mt19937_64 generator(std::random_device{}());  // NOLINT(whitespace/braces)
    std::uniform_int_distribution<size_t> dist(0, bucket_ids_.size() - 1);
    int32_t bucket = bucket_ids_[dist(generator)];
    PAIMON_ASSIGN_OR_RAISE(int16_t bucket_short, ToBucketShort(bucket));
    hash_to_bucket_.emplace(hash, bucket_short);
    return bucket;
}

Result<std::unique_ptr<PartitionIndex>> PartitionIndex::LoadIndex(
    const std::optional<Snapshot>& snapshot, const IndexFileHandler& index_file_handler,
    const BinaryRow& partition, int64_t target_bucket_row_number,
    const std::function<bool(int32_t)>& load_filter,
    const std::function<bool(int32_t)>& bucket_filter) {
    std::unordered_map<int32_t, int16_t> hash_to_bucket;
    std::map<int32_t, int64_t> buckets;

    if (snapshot.has_value()) {
        auto logger = Logger::GetLogger("PartitionIndex");
        PAIMON_ASSIGN_OR_RAISE(
            std::vector<IndexManifestEntry> files,
            index_file_handler.ScanEntries(snapshot.value(), std::string(HashIndexFile::HASH_INDEX),
                                           partition));
        for (const IndexManifestEntry& file : files) {
            PAIMON_ASSIGN_OR_RAISE(int16_t loaded_bucket, ToBucketShort(file.bucket));
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<HashIndexFile> hash_index,
                                   index_file_handler.HashIndex(file.partition, file.bucket));
            const bool is_my_bucket = bucket_filter(file.bucket);
            int64_t scanned_count = 0;
            Status read_status = hash_index->Read(file.index_file, [&](int32_t hash) -> Status {
                if (load_filter(hash)) {
                    hash_to_bucket[hash] = loaded_bucket;
                }
                ++scanned_count;
                return Status::OK();
            });
            if (!read_status.ok()) {
                return read_status.WithMessage(fmt::format(
                    "Failed to load dynamic-bucket hash index '{}' from snapshot {}, partition {}, "
                    "bucket {}: {}",
                    file.index_file->FileName(), snapshot->Id(), partition.ToString(), file.bucket,
                    read_status.message()));
            }
            if (is_my_bucket && scanned_count > 0) {
                buckets[file.bucket] += scanned_count;
            }
            PAIMON_LOG_DEBUG(logger,
                             "Scanned %" PRId64 " dynamic-bucket hashes from snapshot %" PRId64
                             ", partition %s, bucket %d",
                             scanned_count, snapshot->Id(), partition.ToString().c_str(),
                             file.bucket);
        }
    }

    return std::make_unique<PartitionIndex>(std::move(hash_to_bucket), std::move(buckets),
                                            target_bucket_row_number);
}

Status PartitionIndex::ValidateMaxBuckets(int32_t max_buckets) {
    if (max_buckets == -1 || (max_buckets > 0 && max_buckets <= CoreOptions::MAX_DYNAMIC_BUCKETS)) {
        return Status::OK();
    }
    return Status::Invalid(fmt::format("'{}' must be -1 or between 1 and {}, but was {}.",
                                       Options::DYNAMIC_BUCKET_MAX_BUCKETS,
                                       CoreOptions::MAX_DYNAMIC_BUCKETS, max_buckets));
}

Result<int16_t> PartitionIndex::ToBucketShort(int32_t bucket) {
    if (bucket < 0 || bucket >= CoreOptions::MAX_DYNAMIC_BUCKETS) {
        return Status::Invalid(
            fmt::format("Dynamic bucket id must be between 0 and {}, but was {}.",
                        CoreOptions::MAX_DYNAMIC_BUCKETS - 1, bucket));
    }
    return static_cast<int16_t>(bucket);
}

}  // namespace paimon
