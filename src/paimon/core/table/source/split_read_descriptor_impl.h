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

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "arrow/type_fwd.h"
#include "paimon/core/table/source/deletion_file.h"
#include "paimon/table/source/split_read_descriptor.h"

namespace paimon {
class DataFilePathFactory;
class FileSystem;
class MemoryPool;
struct DataFileMeta;

struct SplitReadDescriptor::Impl {
    ReadType read_type = ReadType::TABLE_READ;
    std::shared_ptr<arrow::Schema> read_schema;
    std::vector<PartitionValue> partition;
    std::vector<FileReadDescriptor> files;
    std::unique_ptr<MergeReadInfo> merge_read_info;
};

struct MergeSpec::Impl {
    MergeEngine merge_engine;
    std::shared_ptr<arrow::Schema> primary_key_schema;
    std::shared_ptr<arrow::Schema> sequence_field_schema;
    SortOrder sequence_field_sort_order;
    bool ignore_delete;
    bool use_lookup_merge;
    bool has_deletion_vector;
};

/// All metadata needed to evaluate file-local pruning after the planner is destroyed.
struct FileReadDescriptor::Impl {
    explicit Impl(SimpleDataFileMeta file_meta) : meta(std::move(file_meta)) {}

    SimpleDataFileMeta meta;
    std::string file_format;
    std::shared_ptr<arrow::Schema> file_read_schema;
    std::vector<FieldReadInfo> field_mapping;
    std::shared_ptr<Predicate> push_down_predicate;

    std::shared_ptr<MemoryPool> pool;
    std::shared_ptr<FileSystem> fs;
    std::optional<DeletionFile> deletion_file;
    std::shared_ptr<DataFileMeta> data_file;
    std::shared_ptr<DataFilePathFactory> data_file_path_factory;
    std::shared_ptr<arrow::Schema> write_schema;
    std::shared_ptr<Predicate> file_index_predicate;
    std::shared_ptr<const std::map<std::string, std::string>> file_index_options;
};
}  // namespace paimon
