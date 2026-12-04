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

#include "paimon/common/fs/object_store_file_system.h"

#include <gtest/gtest.h>

#include <array>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "paimon/format/file_format.h"
#include "paimon/format/file_format_factory.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/testing/utils/video_test_utils.h"

namespace paimon::test {
namespace {

TEST(ObjectStoreFileSystemTest, TestParseModificationTime) {
    ASSERT_EQ(1704067200000,
              ObjectStoreFileSystemUtils::ParseModificationTime("2024-01-01T00:00:00.000Z"));
    ASSERT_EQ(1704067200123,
              ObjectStoreFileSystemUtils::ParseModificationTime("2024-01-01T08:00:00.123+08:00"));
    ASSERT_EQ(1704067200000,
              ObjectStoreFileSystemUtils::ParseModificationTime("Mon, 01 Jan 2024 00:00:00 GMT"));
    ASSERT_EQ(FileStatus::kUnknownModificationTime,
              ObjectStoreFileSystemUtils::ParseModificationTime("not-a-timestamp"));
}

using Range = std::pair<int64_t, int64_t>;

class MockObjectStoreClient : public ObjectStoreClient {
 public:
    Result<ObjectMetadata> HeadObject(const ObjectStorePath& path) const override {
        ++head_calls_;
        if (!head_error_.ok()) {
            return head_error_;
        }
        auto iter = objects_.find(path.key);
        if (iter == objects_.end()) {
            return Status::NotExist("not found");
        }
        return ObjectMetadata{path.key, static_cast<int64_t>(iter->second.size()), 1};
    }

    Result<ListObjectsResult> ListObjects(const ObjectStorePath& path, const std::string& token,
                                          int32_t) const override {
        ++list_calls_;
        if (!list_error_.ok()) {
            return list_error_;
        }
        if (!pages_.empty()) {
            return pages_.at(token);
        }
        ListObjectsResult result;
        for (const auto& [key, value] : objects_) {
            if (key.rfind(path.key, 0) == 0) {
                result.objects.push_back(
                    ObjectMetadata{key, static_cast<int64_t>(value.size()), 1});
            }
        }
        return result;
    }

    Result<int64_t> GetObjectRange(const ObjectStorePath& path, int64_t offset, int64_t size,
                                   char* buffer) const override {
        ranges_.emplace_back(offset, size);
        const std::string& value = objects_.at(path.key);
        int64_t available = std::min(size, static_cast<int64_t>(value.size()) - offset);
        if (short_read_) {
            --available;
        }
        std::memcpy(buffer, value.data() + offset, available);
        return available;
    }

    void GetObjectRangeAsync(const ObjectStorePath& path, int64_t offset, int64_t size,
                             char* buffer, std::function<void(Status)>&& callback) const override {
        Result<int64_t> result = GetObjectRange(path, offset, size, buffer);
        callback(result.ok() && result.value() == size ? Status::OK()
                                                       : Status::IOError("short read"));
    }

    std::map<std::string, std::string> objects_;
    std::map<std::string, ListObjectsResult> pages_;
    Status head_error_ = Status::OK();
    Status list_error_ = Status::OK();
    mutable int32_t list_calls_ = 0;
    mutable int32_t head_calls_ = 0;
    mutable std::vector<Range> ranges_;
    bool short_read_ = false;
};

TEST(ObjectStoreFileSystemTest, TestObjectWinsOverPrefix) {
    auto client = std::make_shared<MockObjectStoreClient>();
    client->objects_["foo"] = "file";
    client->objects_["foo/bar"] = "child";
    ObjectStoreFileSystem fs("s3", client);
    ASSERT_OK_AND_ASSIGN(auto status, fs.GetFileStatus("s3://bucket/foo"));
    ASSERT_FALSE(status.IsDir());
    std::vector<FileStatus> statuses;
    ASSERT_OK(fs.ListFileStatus("s3://bucket/foo", &statuses));
    ASSERT_EQ(statuses.size(), 1);
    ASSERT_FALSE(statuses[0].IsDir());
}

TEST(ObjectStoreFileSystemTest, TestExistsAndDirectoryStatus) {
    auto client = std::make_shared<MockObjectStoreClient>();
    ObjectStoreFileSystem fs("s3", client);
    ASSERT_OK_AND_ASSIGN(bool root_exists, fs.Exists("s3://bucket/"));
    ASSERT_TRUE(root_exists);
    client->objects_["dir/file"] = "data";
    ASSERT_OK_AND_ASSIGN(bool file_exists, fs.Exists("s3://bucket/dir/file"));
    ASSERT_TRUE(file_exists);
    ASSERT_OK_AND_ASSIGN(bool directory_exists, fs.Exists("s3://bucket/dir"));
    ASSERT_TRUE(directory_exists);
    ASSERT_OK_AND_ASSIGN(bool missing_exists, fs.Exists("s3://bucket/missing"));
    ASSERT_FALSE(missing_exists);
    ASSERT_OK_AND_ASSIGN(FileStatus status, fs.GetFileStatus("s3://bucket/dir"));
    ASSERT_TRUE(status.IsDir());
    ASSERT_EQ("s3://bucket/dir/", status.GetPath());
    ASSERT_NOK_WITH_MSG(fs.Open("s3://bucket/dir"), "is a directory");
}

TEST(ObjectStoreFileSystemTest, TestHeadErrorIsNotMasked) {
    auto client = std::make_shared<MockObjectStoreClient>();
    client->head_error_ = Status::IOError("access denied");
    client->objects_["foo/bar"] = "child";
    ObjectStoreFileSystem fs("s3", client);
    ASSERT_NOK_WITH_MSG(fs.GetFileStatus("s3://bucket/foo"), "access denied");
    ASSERT_EQ(client->list_calls_, 0);
}

TEST(ObjectStoreFileSystemTest, TestPaginationAndDirectoryMarker) {
    auto client = std::make_shared<MockObjectStoreClient>();
    ListObjectsResult first;
    first.objects.push_back({"dir/", 0, 0});
    first.objects.push_back({"dir/a", 1, 1});
    first.is_truncated = true;
    first.continuation_token = "next";
    ListObjectsResult second;
    second.common_prefixes.push_back("dir/sub/");
    client->pages_[""] = first;
    client->pages_["next"] = second;
    ObjectStoreFileSystem fs("s3", client);
    std::vector<FileStatus> statuses;
    ASSERT_OK(fs.ListFileStatus("s3://bucket/dir/", &statuses));
    ASSERT_EQ(statuses.size(), 2);
    ASSERT_EQ(statuses[0].GetPath(), "s3://bucket/dir/a");
    ASSERT_TRUE(statuses[1].IsDir());

    std::vector<BasicFileStatus> basic_statuses;
    ASSERT_OK(fs.ListDir("s3://bucket/dir/", &basic_statuses));
    ASSERT_EQ(2u, basic_statuses.size());
    ASSERT_EQ("s3://bucket/dir/a", basic_statuses[0].GetPath());
    ASSERT_FALSE(basic_statuses[0].IsDir());
    ASSERT_EQ("s3://bucket/dir/sub/", basic_statuses[1].GetPath());
    ASSERT_TRUE(basic_statuses[1].IsDir());
}

TEST(ObjectStoreFileSystemTest, TestTruncatedPageRequiresContinuationToken) {
    auto client = std::make_shared<MockObjectStoreClient>();
    ListObjectsResult page;
    page.objects.push_back({"dir/a", 1, 1});
    page.is_truncated = true;
    client->pages_[""] = page;
    ObjectStoreFileSystem fs("s3", client);
    std::vector<FileStatus> statuses;
    ASSERT_NOK_WITH_MSG(fs.ListFileStatus("s3://bucket/dir/", &statuses),
                        "did not include a continuation token");
    ASSERT_TRUE(statuses.empty());
}

TEST(ObjectStoreFileSystemTest, TestOpenBucketRootIsDirectory) {
    auto client = std::make_shared<MockObjectStoreClient>();
    ObjectStoreFileSystem fs("s3", client);
    ASSERT_NOK_WITH_MSG(fs.Open("s3://bucket/"), "is a directory");
    ASSERT_EQ(client->head_calls_, 0);
    ASSERT_EQ(client->list_calls_, 0);
}

TEST(ObjectStoreFileSystemTest, TestOpenWithKnownLengthSkipsHead) {
    auto client = std::make_shared<MockObjectStoreClient>();
    client->objects_["file"] = "data";
    ObjectStoreFileSystem fs("s3", client);
    ASSERT_OK_AND_ASSIGN(auto stream, fs.Open(FileStatus("s3://bucket/file", 4)));
    ASSERT_EQ(stream->Length().value(), 4);
    ASSERT_EQ(client->head_calls_, 0);
}

TEST(ObjectStoreFileSystemTest, TestPathWithLeadingSlashes) {
    auto client = std::make_shared<MockObjectStoreClient>();
    client->objects_["file"] = "data";
    ObjectStoreFileSystem fs("s3", client);
    ASSERT_OK_AND_ASSIGN(FileStatus status, fs.GetFileStatus("s3://bucket///file"));
    ASSERT_EQ(status.GetPath(), "s3://bucket/file");
}

TEST(ObjectStoreInputStreamTest, TestSeekAndEmptyRead) {
    auto client = std::make_shared<MockObjectStoreClient>();
    client->objects_["file"] = "data";
    ObjectStoreFileSystem fs("s3", client);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<InputStream> stream, fs.Open("s3://bucket/file"));
    ASSERT_OK_AND_ASSIGN(std::string uri, stream->GetUri());
    ASSERT_EQ("s3://bucket/file", uri);
    ASSERT_OK(stream->Seek(1, FS_SEEK_SET));
    ASSERT_OK(stream->Seek(1, FS_SEEK_CUR));
    std::array<char, 2> buffer{};
    ASSERT_OK_AND_ASSIGN(int64_t bytes_read, stream->Read(buffer.data(), buffer.size()));
    ASSERT_EQ(2, bytes_read);
    ASSERT_EQ("ta", std::string(buffer.data(), buffer.size()));
    ASSERT_OK_AND_ASSIGN(int64_t position, stream->GetPos());
    ASSERT_EQ(4, position);
    ASSERT_OK_AND_ASSIGN(int64_t eof_read, stream->Read(buffer.data(), buffer.size()));
    ASSERT_EQ(0, eof_read);
    bool called = false;
    stream->ReadAsync(nullptr, 0, position, [&called](Status status) {
        called = true;
        ASSERT_OK(status);
    });
    ASSERT_TRUE(called);
    ASSERT_EQ(1u, client->ranges_.size());
}

TEST(ObjectStoreInputStreamTest, TestBoundsCloseAndSeekOverflow) {
    auto client = std::make_shared<MockObjectStoreClient>();
    client->objects_["file"] = std::string(128 * 1024, 'x');
    ObjectStoreFileSystem fs("s3", client, 64 * 1024);
    ASSERT_OK_AND_ASSIGN(auto stream, fs.Open("s3://bucket/file"));
    char data[4];
    bool called = false;
    stream->ReadAsync(data, 4, 128 * 1024 - 2, [&called](Status status) {
        called = true;
        ASSERT_NOK_WITH_MSG(status, "exceeds length");
    });
    ASSERT_TRUE(called);
    ASSERT_NOK_WITH_MSG(stream->Seek(std::numeric_limits<int64_t>::max(), FS_SEEK_END),
                        "object store input position overflows");
    ASSERT_OK(stream->Close());
    called = false;
    stream->ReadAsync(data, 1, 0, [&called, &stream](Status status) {
        called = true;
        ASSERT_NOK_WITH_MSG(status, "is closed");
        ASSERT_NOK_WITH_MSG(stream->GetPos(), "is closed");
    });
    ASSERT_TRUE(called);
}

TEST(ObjectStoreInputStreamTest, TestShortReadFails) {
    auto client = std::make_shared<MockObjectStoreClient>();
    client->objects_["file"] = std::string(128 * 1024, 'x');
    client->short_read_ = true;
    ObjectStoreFileSystem fs("s3", client);
    ASSERT_OK_AND_ASSIGN(auto stream, fs.Open("s3://bucket/file"));
    char data[4];
    ASSERT_NOK_WITH_MSG(stream->Read(data, sizeof(data)),
                        "range read for s3://bucket/file returned");
}

TEST(ObjectStoreInputStreamTest, VideoReaderOpensWithTwoRangeRequests) {
    auto client = std::make_shared<MockObjectStoreClient>();
    ASSERT_OK_AND_ASSIGN(client->objects_["part.video"], ReadJavaVideoFixture("video-v1-moov.hex"));
    ASSERT_OK_AND_ASSIGN(auto format, FileFormatFactory::Get("video", {}));
    ASSERT_OK_AND_ASSIGN(auto builder, format->CreateReaderBuilder(2));

    ObjectStoreFileSystem default_fs("s3", client);
    ObjectStoreFileSystem no_read_ahead_fs("s3", client, 0);
    for (auto* fs : {&default_fs, &no_read_ahead_fs}) {
        SCOPED_TRACE(fs == &default_fs ? "default read-ahead" : "no read-ahead budget");
        client->ranges_.clear();
        ASSERT_OK_AND_ASSIGN(auto input, fs->Open("s3://bucket/part.video"));
        ASSERT_OK_AND_ASSIGN(auto reader, builder->Build(std::move(input)));
        ASSERT_OK_AND_ASSIGN(uint64_t rows, reader->GetNumberOfRows());
        ASSERT_EQ(rows, 2u);
        // The Java fixture has 24 bytes of payload, six bytes of indexes and a 29-byte footer.
        ASSERT_EQ(client->ranges_.size(), 2u);
        ASSERT_EQ(client->ranges_[0], Range(30, 29));
        ASSERT_EQ(client->ranges_[1].first, 24);
    }
}

TEST(ObjectStoreInputStreamTest, TestSequentialReadAheadGrows) {
    auto client = std::make_shared<MockObjectStoreClient>();
    client->objects_["file"] = std::string(1024 * 1024, 'x');
    ObjectStoreFileSystem fs("s3", client);
    ASSERT_OK_AND_ASSIGN(auto stream, fs.Open("s3://bucket/file"));
    std::array<char, 4096> buffer{};
    ASSERT_OK(stream->Read(buffer.data(), buffer.size()));
    ASSERT_EQ(client->ranges_.back(), Range(0, 64 * 1024));
    ASSERT_OK(stream->Seek(64 * 1024, FS_SEEK_SET));
    ASSERT_OK(stream->Read(buffer.data(), buffer.size()));
    ASSERT_EQ(client->ranges_.back(), Range(64 * 1024, 128 * 1024));
}

TEST(ObjectStoreInputStreamTest, TestConsumedBufferReleasesBudget) {
    auto client = std::make_shared<MockObjectStoreClient>();
    client->objects_["file"] = std::string(1024 * 1024, 'x');
    ObjectStoreFileSystem fs("s3", client, 64 * 1024);
    ASSERT_OK_AND_ASSIGN(auto stream, fs.Open("s3://bucket/file"));
    std::array<char, 4096> buffer{};
    for (int32_t i = 0; i < 17; ++i) {
        ASSERT_OK(stream->Read(buffer.data(), buffer.size()));
    }
    ASSERT_EQ(client->ranges_.size(), 2);
    ASSERT_EQ(client->ranges_.back(), Range(64 * 1024, 64 * 1024));
}

TEST(ObjectStoreInputStreamTest, TestBackwardSeekReleasesBudget) {
    auto client = std::make_shared<MockObjectStoreClient>();
    client->objects_["file"] = std::string(1024 * 1024, 'x');
    ObjectStoreFileSystem fs("s3", client, 64 * 1024);
    ASSERT_OK_AND_ASSIGN(auto stream, fs.Open("s3://bucket/file"));
    std::array<char, 4096> buffer{};
    ASSERT_OK(stream->Seek(64 * 1024, FS_SEEK_SET));
    ASSERT_OK(stream->Read(buffer.data(), buffer.size()));
    ASSERT_OK(stream->Seek(0, FS_SEEK_SET));
    ASSERT_OK(stream->Read(buffer.data(), buffer.size()));
    ASSERT_EQ(client->ranges_.back(), Range(0, 64 * 1024));
}

TEST(ObjectStoreInputStreamTest, TestLargeDirectReadReleasesBudget) {
    auto client = std::make_shared<MockObjectStoreClient>();
    client->objects_["file"] = std::string(16 * 1024 * 1024, 'x');
    ObjectStoreFileSystem fs("s3", client, 64 * 1024);
    ASSERT_OK_AND_ASSIGN(auto stream, fs.Open("s3://bucket/file"));
    std::array<char, 4096> small_buffer{};
    ASSERT_OK(stream->Seek(64 * 1024, FS_SEEK_SET));
    ASSERT_OK(stream->Read(small_buffer.data(), small_buffer.size()));
    std::vector<char> large_buffer(8 * 1024 * 1024);
    ASSERT_OK(stream->Seek(1024 * 1024, FS_SEEK_SET));
    ASSERT_OK(stream->Read(large_buffer.data(), large_buffer.size()));
    ASSERT_OK(stream->Seek(0, FS_SEEK_SET));
    ASSERT_OK(stream->Read(small_buffer.data(), small_buffer.size()));
    ASSERT_EQ(client->ranges_.back(), Range(0, 64 * 1024));
}

TEST(ObjectStoreInputStreamTest, TestCompetingStreamsShareBudget) {
    auto client = std::make_shared<MockObjectStoreClient>();
    client->objects_["first"] = std::string(1024 * 1024, 'x');
    client->objects_["second"] = std::string(1024 * 1024, 'x');
    ObjectStoreFileSystem fs("s3", client, 64 * 1024);
    ASSERT_OK_AND_ASSIGN(auto first, fs.Open("s3://bucket/first"));
    ASSERT_OK_AND_ASSIGN(auto second, fs.Open("s3://bucket/second"));
    std::array<char, 4096> buffer{};
    ASSERT_OK(first->Read(buffer.data(), buffer.size()));
    ASSERT_OK(second->Read(buffer.data(), buffer.size()));
    ASSERT_EQ(client->ranges_.back(), Range(0, 4096));
    ASSERT_OK(first->Close());
    ASSERT_OK(second->Seek(100000, FS_SEEK_SET));
    ASSERT_OK(second->Read(buffer.data(), buffer.size()));
    ASSERT_EQ(client->ranges_.back(), Range(100000, 64 * 1024));
}

}  // namespace
}  // namespace paimon::test
