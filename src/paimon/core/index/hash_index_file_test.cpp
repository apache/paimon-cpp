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

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <set>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/ipc/json_simple.h"
#include "fmt/format.h"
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
        return PathUtil::JoinPath(dir_, fmt::format("index-test-{}", counter_++));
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

    std::unordered_set<int32_t> hash_set = {-100, 0, 42, 99999};
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<IndexFileMeta> set_meta,
                         hash_index_file.Write(hash_set.begin(), hash_set.end()));
    ASSERT_EQ(set_meta->RowCount(), static_cast<int64_t>(hash_set.size()));
    ASSERT_OK_AND_ASSIGN(std::vector<int32_t> set_actual, hash_index_file.Read(set_meta));
    std::unordered_set<int32_t> set_actual_set(set_actual.begin(), set_actual.end());
    ASSERT_EQ(set_actual_set, hash_set);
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
    ASSERT_NOK_WITH_MSG(hash_index_file.Read(empty_meta, std::function<Status(int32_t)>{}),
                        "consumer must not be empty");

    auto colliding_factory = std::make_shared<SimpleIndexPathFactory>(dir->Str());
    HashIndexFile colliding_hash_file(fs, colliding_factory);
    ASSERT_FALSE(colliding_hash_file.Write({1, 2}).ok());

    auto external_dir = UniqueTestDirectory::Create("local");
    ASSERT_NE(external_dir, nullptr);
    auto external_path_factory =
        std::make_shared<SimpleIndexPathFactory>(external_dir->Str(), /*is_external=*/true);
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

    auto overflow_meta = std::make_shared<IndexFileMeta>(
        HashIndexFile::HASH_INDEX, "index-truncated", 4, std::numeric_limits<int64_t>::max(),
        /*dv_ranges=*/std::nullopt, /*external_path=*/std::nullopt);
    ASSERT_NOK_WITH_MSG(hash_index_file.Read(overflow_meta), "does not match row_count");

    const int64_t huge_size = std::numeric_limits<int64_t>::max() - 3;
    auto huge_consistent_meta = std::make_shared<IndexFileMeta>(
        HashIndexFile::HASH_INDEX, "index-oversized", huge_size, huge_size / 4,
        /*dv_ranges=*/std::nullopt, /*external_path=*/std::nullopt);
    ASSERT_NOK_WITH_MSG(hash_index_file.Read(huge_consistent_meta),
                        "does not match expected file_size");

    int32_t seen_count = 0;
    ASSERT_NOK_WITH_MSG(external_hash_index_file.Read(external_meta,
                                                      [&seen_count](int32_t) -> Status {
                                                          ++seen_count;
                                                          return Status::Invalid("stop early");
                                                      }),
                        "stop early");
    ASSERT_EQ(seen_count, 1);
}

TEST(HashIndexFileTest, FaultInjectionShortReadShortWriteAndCloseFailure) {
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    auto fs = std::make_shared<LocalFileSystem>();
    auto path_factory = std::make_shared<SimpleIndexPathFactory>(dir->Str());

    HashIndexFile normal_hash_file(fs, path_factory);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<IndexFileMeta> valid_meta,
                         normal_hash_file.Write({1, 2, 3}));

    enum class FaultMode { SHORT_READ, SHORT_WRITE, FAIL_WRITE, FAIL_FLUSH, FAIL_CLOSE };

    struct ShortReadInputStream : public InputStream {
        explicit ShortReadInputStream(std::unique_ptr<InputStream> inner)
            : inner_(std::move(inner)) {}
        Status Seek(int64_t offset, SeekOrigin origin) override {
            return inner_->Seek(offset, origin);
        }
        Result<int64_t> GetPos() const override {
            return inner_->GetPos();
        }
        Result<int64_t> Read(char* buffer, int64_t size) override {
            return inner_->Read(buffer, size > 4 ? size - 4 : size);
        }
        Result<int64_t> Read(char* buffer, int64_t size, int64_t offset) override {
            return inner_->Read(buffer, size, offset);
        }
        void ReadAsync(char* buffer, int64_t size, int64_t offset,
                       std::function<void(Status)>&& callback) override {
            inner_->ReadAsync(buffer, size, offset, std::move(callback));
        }
        Status Close() override {
            return inner_->Close();
        }
        Result<std::string> GetUri() const override {
            return inner_->GetUri();
        }
        Result<int64_t> Length() const override {
            return inner_->Length();
        }
        std::unique_ptr<InputStream> inner_;
    };

    struct FaultOutputStream : public OutputStream {
        FaultOutputStream(std::unique_ptr<OutputStream> inner, FaultMode mode, int32_t* close_calls)
            : inner_(std::move(inner)), mode_(mode), close_calls_(close_calls) {}
        Result<int64_t> Write(const char* buffer, int64_t size) override {
            if (mode_ == FaultMode::FAIL_WRITE) {
                return Status::IOError("injected write failure");
            }
            return inner_->Write(buffer, (mode_ == FaultMode::SHORT_WRITE && size > 4) ? 4 : size);
        }
        Status Flush() override {
            return mode_ == FaultMode::FAIL_FLUSH ? Status::IOError("injected flush failure")
                                                  : inner_->Flush();
        }
        Result<int64_t> GetPos() const override {
            return inner_->GetPos();
        }
        Status Close() override {
            ++(*close_calls_);
            Status s = inner_->Close();
            return mode_ == FaultMode::FAIL_CLOSE ? Status::IOError("injected close failure") : s;
        }
        Result<std::string> GetUri() const override {
            return inner_->GetUri();
        }
        std::unique_ptr<OutputStream> inner_;
        FaultMode mode_;
        int32_t* close_calls_;
    };

    struct FaultFileSystem : public LocalFileSystem {
        FaultFileSystem(FaultMode mode, int32_t* close_calls)
            : mode_(mode), close_calls_(close_calls) {}
        Result<std::unique_ptr<InputStream>> Open(const std::string& path) const override {
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<InputStream> inner, LocalFileSystem::Open(path));
            if (mode_ == FaultMode::SHORT_READ) {
                return std::make_unique<ShortReadInputStream>(std::move(inner));
            }
            return inner;
        }
        Result<std::unique_ptr<OutputStream>> Create(const std::string& path,
                                                     bool overwrite) const override {
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<OutputStream> inner,
                                   LocalFileSystem::Create(path, overwrite));
            last_created_path_ = path;
            return std::make_unique<FaultOutputStream>(std::move(inner), mode_, close_calls_);
        }
        FaultMode mode_;
        int32_t* close_calls_;
        mutable std::string last_created_path_;
    };

    int32_t unused_closes = 0;
    auto short_read_fs = std::make_shared<FaultFileSystem>(FaultMode::SHORT_READ, &unused_closes);
    ASSERT_NOK_WITH_MSG(HashIndexFile(short_read_fs, path_factory).Read(valid_meta),
                        "Unexpected EOF while reading hash index file");

    for (const auto& [mode, expected_msg] : std::vector<std::pair<FaultMode, std::string>>{
             {FaultMode::SHORT_WRITE, "expected 12 bytes but wrote 4"},
             {FaultMode::FAIL_WRITE, "injected write failure"},
             {FaultMode::FAIL_FLUSH, "injected flush failure"},
             {FaultMode::FAIL_CLOSE, "injected close failure"}}) {
        int32_t close_calls = 0;
        auto fault_fs = std::make_shared<FaultFileSystem>(mode, &close_calls);
        ASSERT_NOK_WITH_MSG(HashIndexFile(fault_fs, path_factory).Write({1, 2, 3}), expected_msg);
        EXPECT_EQ(close_calls, 1);
        ASSERT_FALSE(fault_fs->last_created_path_.empty());
        ASSERT_OK_AND_ASSIGN(bool exists, fs->Exists(fault_fs->last_created_path_));
        EXPECT_FALSE(exists);
    }
}

TEST(HashIndexFileTest, JavaWrittenHashIndexCompatibility) {
    auto fs = std::make_shared<LocalFileSystem>();
    const std::string index_dir =
        GetDataDir() + "parquet/pk_dynamic_bucket_mor.db/pk_dynamic_bucket_mor/index";
    auto path_factory = std::make_shared<SimpleIndexPathFactory>(index_dir);
    HashIndexFile hash_index_file(fs, path_factory);

    std::vector<FileStatus> statuses;
    ASSERT_OK(fs->ListFileStatus(index_dir, &statuses));
    std::vector<std::pair<std::string, uint64_t>> index_files;
    for (const auto& status : statuses) {
        if (!status.IsDir()) {
            index_files.emplace_back(PathUtil::GetName(status.GetPath()), status.GetLen());
        }
    }
    std::sort(index_files.begin(), index_files.end());
    ASSERT_EQ(index_files.size(), 2u);

    auto make_meta = [](const std::pair<std::string, uint64_t>& entry) {
        auto file_size = static_cast<int64_t>(entry.second);
        return std::make_shared<IndexFileMeta>(HashIndexFile::HASH_INDEX, entry.first, file_size,
                                               file_size / 4, /*dv_ranges=*/std::nullopt,
                                               /*external_path=*/std::nullopt);
    };

    ASSERT_OK_AND_ASSIGN(std::vector<int32_t> bucket0_hashes,
                         hash_index_file.Read(make_meta(index_files[0])));
    ASSERT_OK_AND_ASSIGN(std::vector<int32_t> bucket1_hashes,
                         hash_index_file.Read(make_meta(index_files[1])));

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
