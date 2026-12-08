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

#include "paimon/core/io/single_file_writer.h"

#include <map>
#include <utility>

#include "arrow/api.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/ipc/json_simple.h"
#include "gtest/gtest.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/core/core_options.h"
#include "paimon/defs.h"
#include "paimon/format/file_format.h"
#include "paimon/format/format_writer.h"
#include "paimon/format/writer_builder.h"
#include "paimon/fs/file_system.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {

class SimpleSingleFileWriter : public SingleFileWriter<int32_t, bool> {
 public:
    SimpleSingleFileWriter(const std::string& compression,
                           std::function<Status(int32_t, ArrowArray*)> converter)
        : SingleFileWriter<int32_t, bool>(compression, converter) {}

    Result<bool> GetResult() override {
        return true;
    }
};

namespace {

// Reports whether the paimon stream was still usable when the format writer was destroyed.
class ProbeFormatWriter : public FormatWriter {
 public:
    ProbeFormatWriter(const std::shared_ptr<OutputStream>& out, bool* stream_usable)
        : out_(out), stream_usable_(stream_usable) {}

    ~ProbeFormatWriter() override {
        *stream_usable_ = out_->Write("x", 1).ok();
    }

    Status AddBatch(::ArrowArray*) override {
        return Status::OK();
    }
    Status Flush() override {
        return Status::OK();
    }
    Status Finish() override {
        return Status::OK();
    }
    Result<bool> ReachTargetSize(bool, int64_t) const override {
        return false;
    }
    std::shared_ptr<Metrics> GetWriterMetrics() const override {
        return nullptr;
    }
    Status AddMetadata(const std::map<std::string, std::string>&) override {
        return Status::OK();
    }

 private:
    std::shared_ptr<OutputStream> out_;
    bool* stream_usable_;
};

class ProbeWriterBuilder : public WriterBuilder {
 public:
    explicit ProbeWriterBuilder(bool* stream_usable) : stream_usable_(stream_usable) {}

    WriterBuilder* WithMemoryPool(const std::shared_ptr<MemoryPool>&) override {
        return this;
    }
    Result<std::unique_ptr<FormatWriter>> Build(const std::shared_ptr<OutputStream>& out,
                                                const std::string&) override {
        return std::make_unique<ProbeFormatWriter>(out, stream_usable_);
    }

 private:
    bool* stream_usable_;
};

class FileAwareProbeWriter final : public FileAwareFormatWriter {
 public:
    explicit FileAwareProbeWriter(std::string* path) : path_(path) {}

    void SetFile(const std::string& path) override {
        *path_ = path;
    }
    bool DeleteFileUponAbort() const override {
        return false;
    }
    Status AddBatch(::ArrowArray*) override {
        return Status::OK();
    }
    Status Flush() override {
        return Status::OK();
    }
    Status Finish() override {
        return Status::OK();
    }
    Result<bool> ReachTargetSize(bool, int64_t) const override {
        return false;
    }
    std::shared_ptr<Metrics> GetWriterMetrics() const override {
        return nullptr;
    }
    Status AddMetadata(const std::map<std::string, std::string>&) override {
        return Status::OK();
    }

 private:
    std::string* path_;
};

class FileAwareProbeWriterBuilder final : public WriterBuilder {
 public:
    explicit FileAwareProbeWriterBuilder(std::string* path) : path_(path) {}

    WriterBuilder* WithMemoryPool(const std::shared_ptr<MemoryPool>&) override {
        return this;
    }
    Result<std::unique_ptr<FormatWriter>> Build(const std::shared_ptr<OutputStream>&,
                                                const std::string&) override {
        return std::make_unique<FileAwareProbeWriter>(path_);
    }

 private:
    std::string* path_;
};

}  // namespace

// A format writer driving a background task must be destroyed while the stream is still usable.
TEST(SingleFileWriterTest, AbortDestroysFormatWriterBeforeClosingStream) {
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    std::string file_path = dir->Str() + "/abort-order";
    bool stream_usable = false;
    SimpleSingleFileWriter writer("none", nullptr);
    ASSERT_OK_AND_ASSIGN(CoreOptions options,
                         CoreOptions::FromMap({{Options::FILE_FORMAT, "orc"}}));
    ASSERT_OK(writer.Init(options.GetFileSystem(), file_path,
                          std::make_shared<ProbeWriterBuilder>(&stream_usable)));
    writer.Abort();
    ASSERT_TRUE(stream_usable);
}

TEST(SingleFileWriterTest, FileAwareWriterReceivesPathAndControlsAbortDeletion) {
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    std::string file_path = dir->Str() + "/file-aware";
    std::string observed_path;
    SimpleSingleFileWriter writer("none", nullptr);
    ASSERT_OK_AND_ASSIGN(CoreOptions options,
                         CoreOptions::FromMap({{Options::FILE_FORMAT, "orc"}}));
    ASSERT_OK(writer.Init(options.GetFileSystem(), file_path,
                          std::make_shared<FileAwareProbeWriterBuilder>(&observed_path)));
    ASSERT_EQ(observed_path, file_path);

    ASSERT_OK(writer.Close());
    ASSERT_OK_AND_ASSIGN(auto abort_executor, writer.GetAbortExecutor());
    abort_executor.Abort();
    writer.Abort();
    ASSERT_OK_AND_ASSIGN(bool exists, options.GetFileSystem()->Exists(file_path));
    ASSERT_TRUE(exists);
}

TEST(SingleFileWriterTest, TestSimple) {
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    std::string file_path = dir->Str() + "/single-file";
    auto data_type = arrow::struct_({arrow::field("col", arrow::int32())});
    auto converter = [&](int32_t value, ::ArrowArray* dest) -> Status {
        std::string value_str = "[[" + std::to_string(value) + "]]";
        auto array =
            arrow::ipc::internal::json::ArrayFromJSON(data_type, value_str.c_str()).ValueOrDie();
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*array, dest));
        return Status::OK();
    };
    SimpleSingleFileWriter writer("zstd", converter);
    ASSERT_OK_AND_ASSIGN(CoreOptions options,
                         CoreOptions::FromMap({{Options::FILE_FORMAT, "orc"}}));
    auto file_format = options.GetWriteFileFormat(/*level=*/0);
    auto file_system = options.GetFileSystem();
    ArrowSchema arrow_schema;
    ASSERT_TRUE(arrow::ExportType(*data_type, &arrow_schema).ok());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<WriterBuilder> writer_builder,
                         file_format->CreateWriterBuilder(&arrow_schema, /*batch_size=*/100));
    ASSERT_OK(writer.Init(file_system, file_path, writer_builder));
    ASSERT_EQ(file_path, writer.GetPath());
    ASSERT_OK(writer.Write(100));
    ASSERT_EQ(1, writer.RecordCount());
    ASSERT_NOK_WITH_MSG(writer.GetAbortExecutor(), "Writer should be closed");
    ASSERT_OK(writer.Close());
    ASSERT_OK_AND_ASSIGN(auto file_status, file_system->GetFileStatus(file_path));
    ASSERT_GT(file_status.GetLen(), 0);
    ASSERT_OK_AND_ASSIGN(auto abort_executor, writer.GetAbortExecutor());
    abort_executor.Abort();
    ASSERT_OK_AND_ASSIGN(auto exist, file_system->Exists(file_path));
    ASSERT_FALSE(exist);
}

TEST(SingleFileWriterTest, TestInvalidConvert) {
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    std::string file_path = dir->Str() + "/single-file";
    auto data_type = arrow::struct_({arrow::field("col", arrow::int32())});
    auto converter = [&](int32_t value, ::ArrowArray* dest) -> Status {
        return Status::Invalid("");
    };
    SimpleSingleFileWriter writer("zstd", converter);
    ASSERT_OK_AND_ASSIGN(CoreOptions options,
                         CoreOptions::FromMap({{Options::FILE_FORMAT, "orc"}}));
    auto file_format = options.GetWriteFileFormat(/*level=*/0);
    auto file_system = options.GetFileSystem();
    ArrowSchema arrow_schema;
    ASSERT_TRUE(arrow::ExportType(*data_type, &arrow_schema).ok());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<WriterBuilder> writer_builder,
                         file_format->CreateWriterBuilder(&arrow_schema, /*batch_size=*/100));
    ASSERT_OK(writer.Init(file_system, file_path, writer_builder));
    ASSERT_NOK(writer.Write(100));
    writer.Abort();
    ASSERT_OK_AND_ASSIGN(auto exist, file_system->Exists(file_path));
    ASSERT_FALSE(exist);
}

TEST(SingleFileWriterTest, CompletionCallbackFailureIsTerminal) {
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    std::string file_path = dir->Str() + "/single-file";
    auto data_type = arrow::struct_({arrow::field("col", arrow::int32())});
    auto converter = [&](int32_t value, ::ArrowArray* dest) -> Status {
        std::string value_str = "[[" + std::to_string(value) + "]]";
        auto array =
            arrow::ipc::internal::json::ArrayFromJSON(data_type, value_str.c_str()).ValueOrDie();
        PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportArray(*array, dest));
        return Status::OK();
    };
    SimpleSingleFileWriter writer("zstd", converter);
    ASSERT_OK_AND_ASSIGN(CoreOptions options,
                         CoreOptions::FromMap({{Options::FILE_FORMAT, "orc"}}));
    auto file_format = options.GetWriteFileFormat(/*level=*/0);
    auto file_system = options.GetFileSystem();
    ArrowSchema arrow_schema;
    ASSERT_TRUE(arrow::ExportType(*data_type, &arrow_schema).ok());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<WriterBuilder> writer_builder,
                         file_format->CreateWriterBuilder(&arrow_schema, /*batch_size=*/100));
    ASSERT_OK(writer.Init(file_system, file_path, writer_builder));
    ASSERT_OK(writer.Write(100));

    int32_t callback_count = 0;
    writer.SetCompletionCallback([&callback_count]() -> Status {
        ++callback_count;
        return Status::Invalid("completion failed");
    });
    ASSERT_NOK_WITH_MSG(writer.Close(), "completion failed");
    ASSERT_EQ(callback_count, 1);
    ASSERT_OK(writer.Close());
    ASSERT_EQ(callback_count, 1);
    ASSERT_OK_AND_ASSIGN(auto exists, file_system->Exists(file_path));
    ASSERT_FALSE(exists);
}

}  // namespace paimon::test
