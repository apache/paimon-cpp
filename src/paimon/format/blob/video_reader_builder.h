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

#pragma once

#include "paimon/common/reader/blob_read_context.h"
#include "paimon/format/blob/video_file_batch_reader.h"
#include "paimon/format/reader_builder.h"
#include "paimon/memory/memory_pool.h"

namespace paimon::blob {

class VideoReaderBuilder : public ReaderBuilder, public BlobReadContextAwareBuilder {
 public:
    VideoReaderBuilder(int32_t batch_size, bool emit_placeholder_sentinel)
        : batch_size_(batch_size), emit_placeholder_sentinel_(emit_placeholder_sentinel) {}

    ReaderBuilder* WithMemoryPool(const std::shared_ptr<MemoryPool>& pool) override {
        pool_ = pool;
        return this;
    }

    void SetBlobReadContext(const std::shared_ptr<BlobReadContext>& context) override {
        blob_context_ = context;
    }

    Result<std::unique_ptr<FileBatchReader>> Build(
        const std::shared_ptr<InputStream>& input) const override {
        return VideoFileBatchReader::Create(input, batch_size_, emit_placeholder_sentinel_,
                                            blob_context_, pool_);
    }

 private:
    int32_t batch_size_;
    bool emit_placeholder_sentinel_;
    std::shared_ptr<MemoryPool> pool_ = GetDefaultPool();
    std::shared_ptr<BlobReadContext> blob_context_;
};

}  // namespace paimon::blob
