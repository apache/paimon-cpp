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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "paimon/core/index/hash_index_file.h"

#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "arrow/api.h"
#include "arrow/ipc/json_simple.h"
#include "gtest/gtest.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/core/bucket/binary_row_key_hasher.h"
#include "paimon/core/index/index_path_factory.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {
namespace {

class SimpleIndexPathFactory : public IndexPathFactory {
 public:
    explicit SimpleIndexPathFactory(std::string dir, bool is_external = false)
        : dir_(std::move(dir)), is_external_(is_external) {}

    std::string NewPath() const override {
        return PathUtil::JoinPath(dir_, "index-test-" + std::to_string(counter_++));
    }

    std::string NewPathFromName(const std::string& file_name) const override {
        return PathUtil::JoinPath(dir_, file_name);
    }

    std::string ToPath(const std::shared_ptr<IndexFileMeta>& file) const override {
        if (file->ExternalPath().has_value()) {
            return file->ExternalPath().value();
        }
        return NewPathFromName(file->FileName());
    }

    bool IsExternalPath() const override {
        return is_external_;
    }

 private:
    std::string dir_;
    bool is_external_;
    mutable std::atomic<int32_t> counter_{0};
};

}  // namespace

TEST(HashIndexFileTest, WriteAndReadRoundTrip) {
    auto dir = UniqueTestDirectory::Create("local");
    ASSERT_NE(dir, nullptr);
    auto fs = std::make_shared<LocalFileSystem>();
    auto path_factory = std::make_shared<SimpleIndexPathFactory>(dir->Str());
    HashIndexFile hash_index_file(fs, path_factory);

    std::vector<int32_t> input;
    input.push_back(0);
    input.push_back(1);
    input.push_back(-1);
    input.push_back(std::numeric_limits<int32_t>::min());
    input.push_back(std::numeric_limits<int32_t>::max());
    for (int32_t i = 0; i < 20000; ++i) {
        input.push_back(i * 2654435761U);
    }

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<IndexFileMeta> meta, hash_index_file.Write(input));
    ASSERT_EQ(meta->IndexType(), HashIndexFile::HASH_INDEX);
    ASSERT_EQ(meta->RowCount(), static_cast<int64_t>(input.size()));
    ASSERT_EQ(meta->FileSize(), static_cast<int64_t>(input.size() * sizeof(int32_t)));
    ASSERT_FALSE(meta->DvRanges().has_value());
    ASSERT_FALSE(meta->ExternalPath().has_value());
    ASSERT_FALSE(meta->GetGlobalIndexMeta().has_value());

    ASSERT_OK_AND_ASSIGN(int64_t actual_file_size, hash_index_file.FileSize(meta));
    ASSERT_EQ(actual_file_size, meta->FileSize());

    ASSERT_OK_AND_ASSIGN(std::vector<int32_t> actual, hash_index_file.Read(meta));
    ASSERT_EQ(actual, input);
}

TEST(HashIndexFileTest, EmptyAndCorruptedFile) {
    auto dir = UniqueTestDirectory::Create("local");
    ASSERT_NE(dir, nullptr);
    auto fs = std::make_shared<LocalFileSystem>();
    auto path_factory = std::make_shared<SimpleIndexPathFactory>(dir->Str());
    HashIndexFile hash_index_file(fs, path_factory);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<IndexFileMeta> empty_meta, hash_index_file.Write({}));
    ASSERT_EQ(empty_meta->RowCount(), 0);
    ASSERT_EQ(empty_meta->FileSize(), 0);
    ASSERT_OK_AND_ASSIGN(std::vector<int32_t> empty_hashes, hash_index_file.Read(empty_meta));
    ASSERT_TRUE(empty_hashes.empty());

    ASSERT_NOK_WITH_MSG(hash_index_file.Read(nullptr), "null IndexFileMeta");

    auto external_path_factory =
        std::make_shared<SimpleIndexPathFactory>(dir->Str(), /*is_external=*/true);
    HashIndexFile external_hash_index_file(fs, external_path_factory);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<IndexFileMeta> external_meta,
                         external_hash_index_file.Write({7, -8, 9}));
    ASSERT_TRUE(external_meta->ExternalPath().has_value());
    ASSERT_OK_AND_ASSIGN(std::vector<int32_t> external_hashes,
                         external_hash_index_file.Read(external_meta));
    ASSERT_EQ(external_hashes, (std::vector<int32_t>{7, -8, 9}));

    std::string bad_file = PathUtil::JoinPath(dir->Str(), "index-corrupt");
    ASSERT_OK(fs->WriteFile(bad_file, "abc", /*overwrite=*/true));
    auto bad_meta = std::make_shared<IndexFileMeta>(HashIndexFile::HASH_INDEX, "index-corrupt", 3,
                                                    0, /*dv_ranges=*/std::nullopt,
                                                    /*external_path=*/std::nullopt);
    ASSERT_NOK_WITH_MSG(hash_index_file.Read(bad_meta), "does not match row_count");

    auto bad_len_file = PathUtil::JoinPath(dir->Str(), "index-bad-len");
    ASSERT_OK(fs->WriteFile(bad_len_file, "abc", /*overwrite=*/true));
    auto bad_len_meta = std::make_shared<IndexFileMeta>(HashIndexFile::HASH_INDEX, "index-bad-len",
                                                        4, 1, /*dv_ranges=*/std::nullopt,
                                                        /*external_path=*/std::nullopt);
    ASSERT_NOK_WITH_MSG(hash_index_file.Read(bad_len_meta), "not a multiple of 4");

    std::string truncated_file = PathUtil::JoinPath(dir->Str(), "index-truncated");
    ASSERT_OK(fs->WriteFile(truncated_file, "", /*overwrite=*/true));
    auto truncated_meta = std::make_shared<IndexFileMeta>(
        HashIndexFile::HASH_INDEX, "index-truncated", 4, 1, /*dv_ranges=*/std::nullopt,
        /*external_path=*/std::nullopt);
    ASSERT_NOK_WITH_MSG(hash_index_file.Read(truncated_meta),
                        "actual byte length 0 does not match expected file_size 4");

    std::string oversized_file = PathUtil::JoinPath(dir->Str(), "index-oversized");
    ASSERT_OK(fs->WriteFile(oversized_file, "12345678", /*overwrite=*/true));
    auto oversized_meta = std::make_shared<IndexFileMeta>(
        HashIndexFile::HASH_INDEX, "index-oversized", 4, 1, /*dv_ranges=*/std::nullopt,
        /*external_path=*/std::nullopt);
    ASSERT_NOK_WITH_MSG(hash_index_file.Read(oversized_meta),
                        "actual byte length 8 does not match expected file_size 4");

    auto neg_meta = std::make_shared<IndexFileMeta>(HashIndexFile::HASH_INDEX, "index-truncated",
                                                    -4, -1, /*dv_ranges=*/std::nullopt,
                                                    /*external_path=*/std::nullopt);
    ASSERT_NOK_WITH_MSG(hash_index_file.Read(neg_meta), "must be non-negative");

    int32_t seen_count = 0;
    ASSERT_NOK_WITH_MSG(external_hash_index_file.Read(external_meta,
                                                      [&seen_count](int32_t) -> Status {
                                                          ++seen_count;
                                                          return Status::Invalid("stop early");
                                                      }),
                        "stop early");
    ASSERT_EQ(seen_count, 1);
}

TEST(HashIndexFileTest, JavaWrittenHashIndexCompatibility) {
    auto fs = std::make_shared<LocalFileSystem>();
    const std::string index_dir =
        GetDataDir() + "parquet/pk_dynamic_bucket_mor.db/pk_dynamic_bucket_mor/index";
    auto path_factory = std::make_shared<SimpleIndexPathFactory>(index_dir);
    HashIndexFile hash_index_file(fs, path_factory);

    auto meta0 = std::make_shared<IndexFileMeta>(
        HashIndexFile::HASH_INDEX, "index-f16c4c48-9e4c-45cc-9c33-d36592e28ed6-0", 12, 3,
        /*dv_ranges=*/std::nullopt, /*external_path=*/std::nullopt);
    auto meta1 = std::make_shared<IndexFileMeta>(
        HashIndexFile::HASH_INDEX, "index-f16c4c48-9e4c-45cc-9c33-d36592e28ed6-1", 12, 3,
        /*dv_ranges=*/std::nullopt, /*external_path=*/std::nullopt);

    ASSERT_OK_AND_ASSIGN(std::vector<int32_t> bucket0_hashes, hash_index_file.Read(meta0));
    ASSERT_OK_AND_ASSIGN(std::vector<int32_t> bucket1_hashes, hash_index_file.Read(meta1));

    auto struct_type = arrow::struct_(
        {arrow::field("id", arrow::int32(), /*nullable=*/false), arrow::field("v", arrow::utf8())});
    auto array = checked_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(
            struct_type, R"([[1,"a"],[2,"b"],[3,"c"],[4,"d"],[5,"e"],[6,"f"]])")
            .ValueOrDie());
    ASSERT_OK_AND_ASSIGN(std::vector<int32_t> cpp_hashes,
                         BinaryRowKeyHasher::ComputeHashes(array, {"id"}, GetDefaultPool().get()));
    ASSERT_EQ(cpp_hashes.size(), 6u);
    EXPECT_EQ(cpp_hashes[0], 1465514398);
    EXPECT_EQ(cpp_hashes[1], 1340390384);
    EXPECT_EQ(cpp_hashes[2], -771300025);

    std::set<int32_t> expected_b0(cpp_hashes.begin(), cpp_hashes.begin() + 3);
    std::set<int32_t> expected_b1(cpp_hashes.begin() + 3, cpp_hashes.end());
    std::set<int32_t> actual_b0(bucket0_hashes.begin(), bucket0_hashes.end());
    std::set<int32_t> actual_b1(bucket1_hashes.begin(), bucket1_hashes.end());
    EXPECT_EQ(actual_b0, expected_b0);
    EXPECT_EQ(actual_b1, expected_b1);
}

}  // namespace paimon::test
