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

#pragma once

#include <functional>
#include <memory>
#include <vector>

#include "arrow/type_fwd.h"
#include "paimon/core/operation/internal_read_context.h"
#include "paimon/core/operation/split_read.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/result.h"
#include "paimon/table/source/table_read.h"

namespace paimon {
class Split;
class Executor;
class FileStorePathFactory;
class InternalReadContext;
class MemoryPool;
class RealtimeSplit;
struct RealtimePartitionBucketView;

class KeyValueTableRead : public TableRead {
 public:
    static Result<std::unique_ptr<KeyValueTableRead>> Create(
        const std::shared_ptr<FileStorePathFactory>& path_factory,
        const std::shared_ptr<InternalReadContext>& context, bool force_keep_delete,
        const std::shared_ptr<MemoryPool>& memory_pool, const std::shared_ptr<Executor>& executor);

    Result<std::unique_ptr<BatchReader>> CreateReader(const std::shared_ptr<Split>& split) override;

    Result<std::unique_ptr<BatchReader>> CreateReader(
        const std::vector<std::shared_ptr<Split>>& splits) override;

    Result<std::unique_ptr<CountReader>> CreateCountReader(
        const std::vector<std::shared_ptr<Split>>& splits) override;

    void ForceKeepDelete(bool force_keep_delete);

 private:
    KeyValueTableRead(std::vector<std::unique_ptr<SplitRead>>&& split_reads,
                      const std::shared_ptr<FileStorePathFactory>& path_factory,
                      const std::shared_ptr<InternalReadContext>& context,
                      const std::shared_ptr<arrow::Schema>& realtime_primary_key_logical_schema,
                      bool force_keep_delete, const std::shared_ptr<MemoryPool>& memory_pool,
                      const std::shared_ptr<Executor>& executor);

    Result<std::unique_ptr<BatchReader>> CreateSplitReader(
        const std::function<Result<std::unique_ptr<BatchReader>>(KeyValueTableRead&)>& open_reader);

    Result<std::unique_ptr<BatchReader>> CreateDiskReader(const std::shared_ptr<Split>& split);

    Result<std::unique_ptr<BatchReader>> CreateRealtimeReader(
        const std::shared_ptr<RealtimeSplit>& realtime_split,
        const RealtimePartitionBucketView& memory);

    std::vector<std::unique_ptr<SplitRead>> split_reads_;
    std::shared_ptr<FileStorePathFactory> path_factory_;
    std::shared_ptr<InternalReadContext> context_;
    std::shared_ptr<arrow::Schema> realtime_primary_key_logical_schema_;
    bool force_keep_delete_;
    std::shared_ptr<MemoryPool> memory_pool_;
    std::shared_ptr<Executor> executor_;
};

}  // namespace paimon
