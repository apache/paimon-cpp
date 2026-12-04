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

#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <utility>

#include "arrow/api.h"
#include "arrow/io/type_fwd.h"
#include "arrow/util/future.h"
#include "gtest/gtest.h"
#include "paimon/common/utils/arrow/arrow_input_stream_adapter.h"
#include "paimon/common/utils/arrow/arrow_output_stream_adapter.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/fs/file_system.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {

namespace {

constexpr char kTestPayload[] = "data";
constexpr int64_t kTestSize = sizeof(kTestPayload) - 1;

class DeferredInputStream : public InputStream {
 public:
    Status Seek(int64_t, SeekOrigin) override {
        return Status::OK();
    }

    Result<int64_t> GetPos() const override {
        return 0;
    }

    Result<int64_t> Read(char* buffer, int64_t size) override {
        if (size != kTestSize) {
            return Status::Invalid("unexpected read size");
        }
        std::memcpy(buffer, kTestPayload, kTestSize);
        return kTestSize;
    }

    Result<int64_t> Read(char* buffer, int64_t size, int64_t) override {
        return Read(buffer, size);
    }

    void ReadAsync(char* buffer, int64_t size, int64_t,
                   std::function<void(Status)>&& callback) override {
        buffer_ = buffer;
        size_ = size;
        callback_ = std::move(callback);
    }

    Status Complete(Status status = Status::OK()) {
        if (closed_) {
            return Status::Invalid("stream closed before async request completed");
        }
        if (!callback_) {
            return Status::Invalid("async request was not started");
        }
        if (size_ != kTestSize) {
            return Status::Invalid("unexpected async read size");
        }
        if (status.ok()) {
            std::memcpy(buffer_, kTestPayload, kTestSize);
        }
        auto callback = std::move(callback_);
        callback(std::move(status));
        return Status::OK();
    }

    Status Close() override {
        closed_ = true;
        return Status::OK();
    }

    Result<std::string> GetUri() const override {
        return std::string("test://input");
    }

    Result<int64_t> Length() const override {
        return kTestSize;
    }

 private:
    char* buffer_ = nullptr;
    int64_t size_ = 0;
    bool closed_ = false;
    std::function<void(Status)> callback_;
};

std::shared_ptr<ArrowInputStreamAdapter> CreateAdapter(
    const std::shared_ptr<DeferredInputStream>& stream,
    const std::shared_ptr<arrow::MemoryPool>& pool) {
    return std::make_shared<ArrowInputStreamAdapter>(stream, kTestSize, pool);
}

}  // namespace

TEST(ArrowStreamAdapterTest, TestInputAndOutputStream) {
    auto test_root_dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(test_root_dir);
    std::string test_root = test_root_dir->Str();
    std::shared_ptr<FileSystem> file_system = std::make_shared<LocalFileSystem>();
    ASSERT_OK(file_system->Mkdirs(test_root));
    std::string file_name = test_root + "/stream.arrow";

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<OutputStream> out,
                         file_system->Create(file_name, /*overwrite=*/true));
    auto out_stream = std::make_unique<ArrowOutputStreamAdapter>(out);
    ASSERT_EQ(out_stream->Tell().ValueOrDie(), 0);
    ASSERT_FALSE(out_stream->closed());

    std::string data = "hello";
    ASSERT_TRUE(out_stream->Write(data.data(), data.length()).ok());
    ASSERT_TRUE(out_stream->Flush().ok());
    ASSERT_EQ(out_stream->Tell().ValueOrDie(), 5);
    // noted that ArrowOutputStreamAdapter::Close() api do nothing except set the closed_ flag.
    ASSERT_TRUE(out_stream->Close().ok());
    ASSERT_TRUE(out_stream->closed());
    ASSERT_OK(out_stream->out_->Close());

    // in stream
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<InputStream> in, file_system->Open(file_name));
    ASSERT_OK_AND_ASSIGN(int64_t length, in->Length());
    auto in_stream =
        std::make_unique<ArrowInputStreamAdapter>(in, length, GetArrowPool(GetDefaultPool()));
    ASSERT_EQ(in_stream->GetSize().ValueOrDie(), static_cast<int64_t>(data.length()));
    ASSERT_EQ(in_stream->Tell().ValueOrDie(), 0);
    ASSERT_FALSE(in_stream->closed());

    char ret[10] = {};
    int64_t read_len = in_stream->Read(data.length(), ret).ValueOrDie();
    ASSERT_EQ(read_len, data.length());
    ASSERT_EQ(std::string(ret, read_len), data);
    ASSERT_EQ(in_stream->Tell().ValueOrDie(), 5);

    ASSERT_TRUE(in_stream->Seek(/*position=*/3).ok());
    std::shared_ptr<arrow::Buffer> buffer = in_stream->Read(/*nbytes=*/2).ValueOrDie();
    ASSERT_EQ(buffer->ToString(), "lo");

    auto fut = in_stream->ReadAsync(arrow::io::default_io_context(), /*position=*/0, /*nbytes=*/5);
    auto buffer2 = fut.result().ValueOrDie();
    ASSERT_EQ(data, buffer2->ToString());

    arrow::io::RandomAccessFile& file = *in_stream;
    const auto& bytes_read = in_stream->StorageReadBytes();
    const auto bytes_before_short_read = bytes_read->load();
    ASSERT_EQ(12, bytes_before_short_read);
    auto short_read = file.ReadAsync(/*position=*/3, /*nbytes=*/5);
    ASSERT_TRUE(short_read.status().ok()) << short_read.status();
    ASSERT_EQ("lo", short_read.result().ValueOrDie()->ToString());
    auto exact_read = file.ReadAsync(/*position=*/3, /*nbytes=*/5, /*allow_short_read=*/false);
    ASSERT_TRUE(exact_read.status().IsIOError()) << exact_read.status();
    auto eof_read = file.ReadAsync(/*position=*/5, /*nbytes=*/2, /*allow_short_read=*/true);
    ASSERT_TRUE(eof_read.status().ok()) << eof_read.status();
    ASSERT_EQ(0, eof_read.result().ValueOrDie()->size());
    ASSERT_TRUE(file.ReadAsync(/*position=*/5, /*nbytes=*/1, /*allow_short_read=*/false)
                    .status()
                    .IsIOError());
    ASSERT_TRUE(file.ReadAsync(/*position=*/6, /*nbytes=*/1).status().IsIOError());
    ASSERT_TRUE(file.ReadAsync(/*position=*/-1, /*nbytes=*/1).status().IsInvalid());
    ASSERT_TRUE(file.ReadAsync(/*position=*/0, /*nbytes=*/-1).status().IsInvalid());
    auto zero_length_read =
        file.ReadAsync(/*position=*/5, /*nbytes=*/0, /*allow_short_read=*/false);
    ASSERT_TRUE(zero_length_read.status().ok()) << zero_length_read.status();
    ASSERT_EQ(0, zero_length_read.result().ValueOrDie()->size());
    ASSERT_EQ(bytes_before_short_read + 2, bytes_read->load());

    auto many_reads = file.ReadManyAsync({{0, 2}, {3, 5}});
    ASSERT_EQ(2U, many_reads.size());
    ASSERT_TRUE(many_reads[0].status().ok()) << many_reads[0].status();
    ASSERT_EQ("he", many_reads[0].result().ValueOrDie()->ToString());
    ASSERT_TRUE(many_reads[1].status().IsIOError()) << many_reads[1].status();
    ASSERT_EQ(bytes_before_short_read + 4, bytes_read->load());

    auto buffer3 = in_stream->ReadAt(/*position=*/1, /*nbytes=*/2).ValueOrDie();
    ASSERT_EQ(buffer3->ToString(), "el");
    auto exact_read_at =
        in_stream->ReadAt(/*position=*/1, /*nbytes=*/2, /*allow_short_read=*/false);
    ASSERT_TRUE(exact_read_at.ok()) << exact_read_at.status();
    ASSERT_EQ("el", exact_read_at.ValueOrDie()->ToString());
    int64_t read_len2 = in_stream->ReadAt(/*position=*/4, /*nbytes=*/1, ret).ValueOrDie();
    ASSERT_EQ(read_len2, 1);
    ASSERT_EQ(std::string(ret, read_len2), "o");
    ASSERT_EQ(bytes_before_short_read + 9, bytes_read->load());

    ASSERT_TRUE(in_stream->Close().ok());
    ASSERT_TRUE(in_stream->closed());
    ASSERT_TRUE(file.ReadAsync(/*position=*/0, /*nbytes=*/1).status().IsInvalid());
}

TEST(ArrowStreamAdapterTest, TestReadKeepsMemoryPoolAliveUntilBufferReleased) {
    auto stream = std::make_shared<DeferredInputStream>();
    std::shared_ptr<arrow::MemoryPool> pool(GetArrowPool(GetDefaultPool()));
    auto adapter = CreateAdapter(stream, pool);
    ASSERT_NE(adapter, nullptr);

    std::shared_ptr<arrow::Buffer> buffer = adapter->Read(kTestSize).ValueOrDie();
    adapter.reset();
    pool.reset();

    ASSERT_EQ(buffer->ToString(), kTestPayload);
    buffer.reset();
}

TEST(ArrowStreamAdapterTest, TestReadAtKeepsMemoryPoolAliveUntilBufferReleased) {
    auto stream = std::make_shared<DeferredInputStream>();
    std::shared_ptr<arrow::MemoryPool> pool(GetArrowPool(GetDefaultPool()));
    auto adapter = CreateAdapter(stream, pool);
    ASSERT_NE(adapter, nullptr);

    std::shared_ptr<arrow::Buffer> buffer = adapter->ReadAt(0, kTestSize).ValueOrDie();
    adapter.reset();
    pool.reset();

    ASSERT_EQ(buffer->ToString(), kTestPayload);
    buffer.reset();
}

TEST(ArrowStreamAdapterTest, TestAsyncReadKeepsFileAndMemoryPoolAlive) {
    for (const Status& completion : {Status::OK(), Status::IOError("async read failed")}) {
        SCOPED_TRACE(completion.ToString());
        auto stream = std::make_shared<DeferredInputStream>();
        std::shared_ptr<arrow::MemoryPool> pool(GetArrowPool(GetDefaultPool()));
        auto adapter = CreateAdapter(stream, pool);
        const std::weak_ptr<ArrowInputStreamAdapter> adapter_lifetime = adapter;
        const auto bytes_read = adapter->StorageReadBytes();

        auto future = adapter->ReadAsync(arrow::io::default_io_context(), /*position=*/0,
                                         /*nbytes=*/kTestSize, /*allow_short_read=*/false);
        adapter.reset();
        pool.reset();
        ASSERT_FALSE(adapter_lifetime.expired());

        ASSERT_OK(stream->Complete(completion));
        ASSERT_TRUE(adapter_lifetime.expired());
        if (completion.ok()) {
            std::shared_ptr<arrow::Buffer> buffer = future.MoveResult().ValueOrDie();
            ASSERT_EQ(buffer->ToString(), kTestPayload);
            ASSERT_EQ(kTestSize, bytes_read->load());
            buffer.reset();
        } else {
            ASSERT_TRUE(future.status().IsIOError());
            ASSERT_EQ(future.status().message(), "async read failed");
            ASSERT_EQ(0, bytes_read->load());
        }
    }
}

}  // namespace paimon::test
