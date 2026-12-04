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

#include "paimon/core/append/append_write_buffer.h"

#include <map>
#include <memory>
#include <string>
#include <vector>

#include "arrow/api.h"
#include "arrow/array/concatenate.h"
#include "arrow/ipc/json_simple.h"
#include "gtest/gtest.h"
#include "paimon/common/factories/io_hook.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/core/core_options.h"
#include "paimon/core/disk/io_manager.h"
#include "paimon/defs.h"
#include "paimon/fs/file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {

class AppendWriteBufferTest : public testing::Test {
 public:
    void SetUp() override {
        pool_ = GetDefaultPool();
        schema_ = arrow::schema(
            {arrow::field("id", arrow::int32()), arrow::field("name", arrow::utf8())});
        tmp_dir_ = UniqueTestDirectory::Create();
        ASSERT_TRUE(tmp_dir_);
        io_manager_ = std::make_shared<IOManager>(tmp_dir_->Str(), tmp_dir_->GetFileSystem());
    }

    CoreOptions CreateOptions(const std::map<std::string, std::string>& overrides = {}) const {
        std::map<std::string, std::string> raw_options = {{Options::FILE_SYSTEM, "local"}};
        for (const auto& [key, value] : overrides) {
            raw_options[key] = value;
        }
        return CoreOptions::FromMap(raw_options).value();
    }

    std::shared_ptr<arrow::StructArray> MakeBatch(const std::string& json) const {
        auto array =
            arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema_->fields()), json)
                .ValueOrDie();
        return checked_pointer_cast<arrow::StructArray>(array);
    }

    Result<std::shared_ptr<arrow::Array>> ReplayAll(const AppendWriteBuffer& buffer) const {
        arrow::ArrayVector batches;
        PAIMON_RETURN_NOT_OK(
            buffer.Replay([&batches](const std::shared_ptr<arrow::StructArray>& batch) -> Status {
                batches.push_back(batch);
                return Status::OK();
            }));
        if (batches.empty()) {
            return std::shared_ptr<arrow::Array>();
        }
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> result,
                                          arrow::Concatenate(batches));
        return result;
    }

    Result<bool> AllExist(const std::vector<FileIOChannel::ID>& channels) const {
        for (const FileIOChannel::ID& channel : channels) {
            PAIMON_ASSIGN_OR_RAISE(bool exist,
                                   tmp_dir_->GetFileSystem()->Exists(channel.GetPath()));
            if (!exist) {
                return false;
            }
        }
        return true;
    }

    Result<bool> AnyExist(const std::vector<FileIOChannel::ID>& channels) const {
        for (const FileIOChannel::ID& channel : channels) {
            PAIMON_ASSIGN_OR_RAISE(bool exist,
                                   tmp_dir_->GetFileSystem()->Exists(channel.GetPath()));
            if (exist) {
                return true;
            }
        }
        return false;
    }

    /// Returns the paths of the files in the spill directory.
    Result<std::vector<std::string>> ListSpillFiles() const {
        PAIMON_ASSIGN_OR_RAISE(std::string spill_dir, io_manager_->GetSpillDir());
        std::vector<BasicFileStatus> statuses;
        PAIMON_RETURN_NOT_OK(tmp_dir_->GetFileSystem()->ListDir(spill_dir, &statuses));
        std::vector<std::string> files;
        for (const BasicFileStatus& status : statuses) {
            if (!status.IsDir()) {
                files.push_back(status.GetPath());
            }
        }
        return files;
    }

 protected:
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<arrow::Schema> schema_;
    std::unique_ptr<UniqueTestDirectory> tmp_dir_;
    std::shared_ptr<IOManager> io_manager_;
};

TEST_F(AppendWriteBufferTest, TestInMemoryBufferAndEnableSpill) {
    AppendWriteBuffer buffer(CreateOptions(), schema_, /*io_manager=*/nullptr,
                             /*enable_multi_thread_spill=*/false, pool_);
    ASSERT_FALSE(buffer.IsSpillable());
    ASSERT_FALSE(buffer.HasData());
    ASSERT_EQ(0, buffer.GetMemoryUsage());

    // Empty batches are not buffered.
    buffer.Write(MakeBatch("[]"));
    ASSERT_FALSE(buffer.HasData());

    buffer.Write(MakeBatch(R"([[1, "a"], [2, "b"]])"));
    ASSERT_TRUE(buffer.HasData());
    ASSERT_GT(buffer.GetMemoryUsage(), 0);

    ASSERT_OK_AND_ASSIGN(bool spill_handled, buffer.TrySpill());
    ASSERT_FALSE(spill_handled);
    ASSERT_GT(buffer.GetMemoryUsage(), 0);
    ASSERT_TRUE(buffer.GetSpillChannels().empty());

    // Enabling spill keeps the buffered rows and spills them on the next flush.
    buffer.EnableSpill(io_manager_);
    ASSERT_TRUE(buffer.IsSpillable());
    ASSERT_OK_AND_ASSIGN(spill_handled, buffer.TrySpill());
    ASSERT_TRUE(spill_handled);
    ASSERT_EQ(0, buffer.GetMemoryUsage());
    ASSERT_EQ(1, buffer.GetSpillChannels().size());

    buffer.Write(MakeBatch(R"([[3, "c"]])"));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> replayed, ReplayAll(buffer));
    ASSERT_TRUE(replayed->Equals(*MakeBatch(R"([[1, "a"], [2, "b"], [3, "c"]])")));

    buffer.Clear();
    ASSERT_FALSE(buffer.HasData());
    ASSERT_EQ(0, buffer.GetMemoryUsage());
}

TEST_F(AppendWriteBufferTest, TestSpillAndReplayInWriteOrder) {
    for (bool enable_multi_thread_spill : {false, true}) {
        SCOPED_TRACE(::testing::Message()
                     << "enable_multi_thread_spill=" << enable_multi_thread_spill);
        AppendWriteBuffer buffer(CreateOptions(), schema_, io_manager_, enable_multi_thread_spill,
                                 pool_);
        ASSERT_TRUE(buffer.IsSpillable());

        buffer.Write(MakeBatch(R"([[1, "a"], [2, "b"]])"));
        ASSERT_OK_AND_ASSIGN(bool spill_handled, buffer.TrySpill());
        ASSERT_TRUE(spill_handled);
        ASSERT_EQ(0, buffer.GetMemoryUsage());
        ASSERT_EQ(1, buffer.GetSpillChannels().size());
        ASSERT_GT(buffer.GetDiskUsage(), 0);

        // A row that is null at the top level stays null after the spill.
        buffer.Write(MakeBatch(R"([[3, "c"], null])"));
        ASSERT_OK_AND_ASSIGN(spill_handled, buffer.TrySpill());
        ASSERT_TRUE(spill_handled);
        ASSERT_EQ(2, buffer.GetSpillChannels().size());

        buffer.Write(MakeBatch(R"([[4, "d"], [5, null]])"));
        ASSERT_GT(buffer.GetMemoryUsage(), 0);

        std::vector<FileIOChannel::ID> channels = buffer.GetSpillChannels();
        ASSERT_OK_AND_ASSIGN(bool all_exist, AllExist(channels));
        ASSERT_TRUE(all_exist);

        // Spilled batches come first, then the batches still in memory, all in write order.
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> replayed, ReplayAll(buffer));
        auto expected = MakeBatch(R"([[1, "a"], [2, "b"], [3, "c"], null, [4, "d"], [5, null]])");
        ASSERT_TRUE(replayed->Equals(*expected)) << replayed->ToString();

        // Replay leaves the buffer unchanged.
        ASSERT_TRUE(buffer.HasData());
        ASSERT_OK_AND_ASSIGN(all_exist, AllExist(channels));
        ASSERT_TRUE(all_exist);

        buffer.Clear();
        ASSERT_FALSE(buffer.HasData());
        ASSERT_EQ(0, buffer.GetDiskUsage());
        ASSERT_OK_AND_ASSIGN(bool any_exist, AnyExist(channels));
        ASSERT_FALSE(any_exist);
    }
}

TEST_F(AppendWriteBufferTest, TestReplayRejectsSpillFileOfAnotherSchema) {
    AppendWriteBuffer buffer(CreateOptions(), schema_, io_manager_,
                             /*enable_multi_thread_spill=*/false, pool_);
    buffer.Write(MakeBatch(R"([[1, "a"]])"));
    ASSERT_OK_AND_ASSIGN(bool spill_handled, buffer.TrySpill());
    ASSERT_TRUE(spill_handled);
    const std::string spill_path = buffer.GetSpillChannels()[0].GetPath();

    // Replace the spill file with a readable Arrow IPC file of another schema.
    auto other_schema = arrow::schema({arrow::field("x", arrow::int64())});
    AppendWriteBuffer other(CreateOptions(), other_schema, io_manager_,
                            /*enable_multi_thread_spill=*/false, pool_);
    other.Write(checked_pointer_cast<arrow::StructArray>(
        arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(other_schema->fields()), "[[1]]")
            .ValueOrDie()));
    ASSERT_OK_AND_ASSIGN(spill_handled, other.TrySpill());
    ASSERT_TRUE(spill_handled);
    std::shared_ptr<FileSystem> fs = tmp_dir_->GetFileSystem();
    ASSERT_OK(fs->Delete(spill_path));
    ASSERT_OK(fs->Rename(other.GetSpillChannels()[0].GetPath(), spill_path));

    ASSERT_NOK_WITH_MSG(ReplayAll(buffer).status(), "does not match the write buffer schema");
}

TEST_F(AppendWriteBufferTest, TestSpillDiskBudget) {
    AppendWriteBuffer buffer(CreateOptions({{Options::WRITE_BUFFER_SPILL_MAX_DISK_SIZE, "1b"}}),
                             schema_, io_manager_,
                             /*enable_multi_thread_spill=*/false, pool_);
    buffer.Write(MakeBatch(R"([[1, "a"]])"));
    ASSERT_OK_AND_ASSIGN(bool spill_handled, buffer.TrySpill());
    ASSERT_TRUE(spill_handled);
    std::vector<FileIOChannel::ID> channels = buffer.GetSpillChannels();
    ASSERT_EQ(1, channels.size());
    int64_t disk_usage = buffer.GetDiskUsage();
    ASSERT_GT(disk_usage, 0);

    // The budget is used up: the buffer refuses to spill again and keeps its rows in memory.
    buffer.Write(MakeBatch(R"([[2, "b"]])"));
    uint64_t memory_usage = buffer.GetMemoryUsage();
    ASSERT_GT(memory_usage, 0);
    ASSERT_OK_AND_ASSIGN(spill_handled, buffer.TrySpill());
    ASSERT_FALSE(spill_handled);
    ASSERT_EQ(1, buffer.GetSpillChannels().size());
    ASSERT_EQ(memory_usage, buffer.GetMemoryUsage());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> replayed, ReplayAll(buffer));
    ASSERT_TRUE(replayed->Equals(*MakeBatch(R"([[1, "a"], [2, "b"]])")));

    // A spill file that fails to be deleted is no longer replayed, but still uses up the budget.
    auto io_hook = IOHook::GetInstance();
    io_hook->Reset(0, IOHook::Mode::RETURN_ERROR);
    buffer.Clear();
    io_hook->Clear();
    ASSERT_FALSE(buffer.HasData());
    ASSERT_EQ(disk_usage, buffer.GetDiskUsage());
    ASSERT_OK_AND_ASSIGN(bool all_exist, AllExist(channels));
    ASSERT_TRUE(all_exist);
    buffer.Write(MakeBatch(R"([[3, "c"]])"));
    ASSERT_OK_AND_ASSIGN(spill_handled, buffer.TrySpill());
    ASSERT_FALSE(spill_handled);
    ASSERT_OK_AND_ASSIGN(replayed, ReplayAll(buffer));
    ASSERT_TRUE(replayed->Equals(*MakeBatch(R"([[3, "c"]])")));

    // The next Clear() deletes it again and frees the budget.
    buffer.Clear();
    ASSERT_EQ(0, buffer.GetDiskUsage());
    ASSERT_OK_AND_ASSIGN(bool any_exist, AnyExist(channels));
    ASSERT_FALSE(any_exist);
    buffer.Write(MakeBatch(R"([[4, "d"]])"));
    ASSERT_OK_AND_ASSIGN(spill_handled, buffer.TrySpill());
    ASSERT_TRUE(spill_handled);
}

TEST_F(AppendWriteBufferTest, TestClearDeletesFileOfFailedSpill) {
    // Create the spill directory first: failing to create it only stops spilling.
    ASSERT_OK(io_manager_->GetSpillDir());
    auto io_hook = IOHook::GetInstance();
    bool left_file = false;
    bool spilled = false;
    for (int64_t pos = 0; pos < 100 && !spilled; ++pos) {
        SCOPED_TRACE(::testing::Message() << "io error position=" << pos);
        AppendWriteBuffer buffer(CreateOptions(), schema_, io_manager_,
                                 /*enable_multi_thread_spill=*/false, pool_);
        buffer.Write(MakeBatch(R"([[1, "a"]])"));

        // Every IO from `pos` on fails, so a failed spill also fails to delete its own file, e.g.
        // when getting the size of the written file fails.
        io_hook->Reset(pos, IOHook::Mode::RETURN_ERROR);
        Result<bool> spill_handled = buffer.TrySpill();
        io_hook->Clear();
        ASSERT_OK_AND_ASSIGN(std::vector<std::string> files, ListSpillFiles());
        if (spill_handled.ok()) {
            ASSERT_TRUE(spill_handled.value());
            ASSERT_EQ(1, files.size());
            spilled = true;
        } else {
            left_file = left_file || !files.empty();
            // The rows stay in memory and the partial file is never replayed.
            ASSERT_TRUE(buffer.GetSpillChannels().empty());
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Array> replayed, ReplayAll(buffer));
            ASSERT_TRUE(replayed->Equals(*MakeBatch(R"([[1, "a"]])")));
        }
        buffer.Clear();
        ASSERT_OK_AND_ASSIGN(files, ListSpillFiles());
        ASSERT_TRUE(files.empty()) << files[0];
    }
    ASSERT_TRUE(left_file);
    ASSERT_TRUE(spilled);
}

TEST_F(AppendWriteBufferTest, TestDestructorDeletesSpillFiles) {
    std::vector<FileIOChannel::ID> channels;
    {
        AppendWriteBuffer buffer(CreateOptions(), schema_, io_manager_,
                                 /*enable_multi_thread_spill=*/false, pool_);
        buffer.Write(MakeBatch(R"([[1, "a"]])"));
        ASSERT_OK_AND_ASSIGN(bool spill_handled, buffer.TrySpill());
        ASSERT_TRUE(spill_handled);
        channels = buffer.GetSpillChannels();
        ASSERT_OK_AND_ASSIGN(bool all_exist, AllExist(channels));
        ASSERT_TRUE(all_exist);
    }
    ASSERT_OK_AND_ASSIGN(bool any_exist, AnyExist(channels));
    ASSERT_FALSE(any_exist);
}

}  // namespace paimon::test
