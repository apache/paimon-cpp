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

#include "paimon/bucket/bucket_assigner.h"

#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "fmt/format.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/data/binary_row_writer.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/bucket/binary_row_key_hasher.h"
#include "paimon/core/index/internal_bucket_assigner.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/file_store_table.h"
#include "paimon/core/table/table_factory.h"
#include "paimon/core/utils/context_utils.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/write_context.h"

namespace paimon {
namespace {

class DynamicBucketAssigner : public BucketAssigner {
 public:
    static Result<std::unique_ptr<BucketAssigner>> Create(
        std::unique_ptr<InternalBucketAssigner>&& internal_assigner,
        const std::shared_ptr<TableSchema>& table_schema,
        const std::shared_ptr<FileStorePathFactory>& path_factory,
        const std::shared_ptr<MemoryPool>& pool) {
        PAIMON_ASSIGN_OR_RAISE(std::vector<std::string> trimmed_primary_keys,
                               table_schema->TrimmedPrimaryKeys());
        return std::unique_ptr<BucketAssigner>(new DynamicBucketAssigner(
            std::move(internal_assigner), table_schema->LogicalArrowSchema(),
            table_schema->PartitionKeys(), std::move(trimmed_primary_keys), path_factory, pool));
    }

    Result<int32_t> Assign(const std::map<std::string, std::string>& partition,
                           int32_t key_hash) override {
        PAIMON_ASSIGN_OR_RAISE(BinaryRow partition_row, path_factory_->ToBinaryRow(partition));
        return internal_assigner_->Assign(partition_row, key_hash);
    }

    Status Assign(const std::map<std::string, std::string>& partition, ArrowArray* records,
                  ArrowSchema* schema, int32_t* bucket_ids) override {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::StructArray> struct_array,
                               ImportStructRecords(records, schema, bucket_ids));
        PAIMON_ASSIGN_OR_RAISE(BinaryRow partition_row, path_factory_->ToBinaryRow(partition));
        PAIMON_RETURN_NOT_OK(ValidateFieldTypes(struct_array, trimmed_primary_keys_));
        if (struct_array->length() == 0) {
            return Status::OK();
        }
        PAIMON_ASSIGN_OR_RAISE(
            std::vector<int32_t> key_hashes,
            BinaryRowKeyHasher::ComputeHashes(struct_array, trimmed_primary_keys_, pool_.get()));
        for (size_t i = 0; i < key_hashes.size(); ++i) {
            PAIMON_ASSIGN_OR_RAISE(int32_t bucket,
                                   internal_assigner_->Assign(partition_row, key_hashes[i]));
            bucket_ids[i] = bucket;
        }
        return Status::OK();
    }

    Status Assign(ArrowArray* records, ArrowSchema* schema, int32_t* bucket_ids) override {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::StructArray> struct_array,
                               ImportStructRecords(records, schema, bucket_ids));
        PAIMON_RETURN_NOT_OK(ValidateFieldTypes(struct_array, partition_keys_));
        PAIMON_RETURN_NOT_OK(ValidateFieldTypes(struct_array, trimmed_primary_keys_));
        if (struct_array->length() == 0) {
            return Status::OK();
        }

        std::vector<BinaryRowKeyHasher::FieldWriter> partition_writers;
        const auto num_part_fields = static_cast<int32_t>(partition_keys_.size());
        partition_writers.reserve(num_part_fields);
        for (int32_t col = 0; col < num_part_fields; ++col) {
            std::shared_ptr<arrow::Array> field =
                struct_array->GetFieldByName(partition_keys_[col]);
            PAIMON_ASSIGN_OR_RAISE(BinaryRowKeyHasher::FieldWriter write_func,
                                   BinaryRowKeyHasher::MakeFieldWriter(col, field));
            partition_writers.push_back(std::move(write_func));
        }

        PAIMON_ASSIGN_OR_RAISE(
            std::vector<int32_t> key_hashes,
            BinaryRowKeyHasher::ComputeHashes(struct_array, trimmed_primary_keys_, pool_.get()));
        if (num_part_fields == 0) {
            const BinaryRow empty_partition = BinaryRow::EmptyRow();
            for (size_t i = 0; i < key_hashes.size(); ++i) {
                PAIMON_ASSIGN_OR_RAISE(int32_t bucket,
                                       internal_assigner_->Assign(empty_partition, key_hashes[i]));
                bucket_ids[i] = bucket;
            }
            return Status::OK();
        }

        BinaryRow partition_row(num_part_fields);
        BinaryRowWriter row_writer(&partition_row, /*initial_size=*/1024, pool_.get());
        for (size_t i = 0; i < key_hashes.size(); ++i) {
            row_writer.Reset();
            for (int32_t col = 0; col < num_part_fields; ++col) {
                partition_writers[col](static_cast<int32_t>(i), &row_writer);
            }
            row_writer.Complete();
            PAIMON_ASSIGN_OR_RAISE(int32_t bucket,
                                   internal_assigner_->Assign(partition_row, key_hashes[i]));
            bucket_ids[i] = bucket;
        }
        return Status::OK();
    }

    Status PrepareCommit(int64_t commit_identifier) override {
        return internal_assigner_->PrepareCommit(commit_identifier);
    }

 private:
    static Result<std::shared_ptr<arrow::StructArray>> ImportStructRecords(ArrowArray* records,
                                                                           ArrowSchema* schema,
                                                                           int32_t* bucket_ids) {
        ScopeGuard release_guard([records, schema]() {
            if (records != nullptr) {
                ArrowArrayRelease(records);
            }
            if (schema != nullptr) {
                ArrowSchemaRelease(schema);
            }
        });
        if (records == nullptr || schema == nullptr) {
            return Status::Invalid("records and schema must not be null.");
        }
        if (records->length > 0 && bucket_ids == nullptr) {
            return Status::Invalid("bucket_ids must not be null.");
        }
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> imported,
                                          arrow::ImportArray(records, schema));
        if (!imported || imported->type_id() != arrow::Type::STRUCT) {
            return Status::Invalid("records must be an Arrow StructArray.");
        }
        return checked_pointer_cast<arrow::StructArray>(imported);
    }

    Status ValidateFieldTypes(const std::shared_ptr<arrow::StructArray>& struct_array,
                              const std::vector<std::string>& field_names) const {
        for (const std::string& name : field_names) {
            std::shared_ptr<arrow::Array> actual = struct_array->GetFieldByName(name);
            if (actual == nullptr) {
                return Status::Invalid(fmt::format("Cannot find field '{}' in records.", name));
            }
            std::shared_ptr<arrow::Field> expected = expected_schema_->GetFieldByName(name);
            if (expected != nullptr && !actual->type()->Equals(*expected->type())) {
                return Status::Invalid(
                    fmt::format("Field '{}' type '{}' does not match table schema type '{}'.", name,
                                actual->type()->ToString(), expected->type()->ToString()));
            }
        }
        return Status::OK();
    }

    DynamicBucketAssigner(std::unique_ptr<InternalBucketAssigner>&& internal_assigner,
                          const std::shared_ptr<arrow::Schema>& expected_schema,
                          std::vector<std::string> partition_keys,
                          std::vector<std::string> trimmed_primary_keys,
                          const std::shared_ptr<FileStorePathFactory>& path_factory,
                          const std::shared_ptr<MemoryPool>& pool)
        : internal_assigner_(std::move(internal_assigner)),
          expected_schema_(expected_schema),
          partition_keys_(std::move(partition_keys)),
          trimmed_primary_keys_(std::move(trimmed_primary_keys)),
          path_factory_(path_factory),
          pool_(pool) {}

    std::unique_ptr<InternalBucketAssigner> internal_assigner_;
    std::shared_ptr<arrow::Schema> expected_schema_;
    std::vector<std::string> partition_keys_;
    std::vector<std::string> trimmed_primary_keys_;
    std::shared_ptr<FileStorePathFactory> path_factory_;
    std::shared_ptr<MemoryPool> pool_;
};

Result<std::shared_ptr<FileStoreTable>> ResolveFileStoreTable(
    const std::unique_ptr<WriteContext>& context) {
    PAIMON_RETURN_NOT_OK(ContextUtils::CheckOperatorContext(context, "bucket assigner"));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Table> table, TableFactory::Create(context.get()));
    auto file_store_table = std::dynamic_pointer_cast<FileStoreTable>(table);
    if (file_store_table == nullptr) {
        return Status::Invalid(
            "BucketAssigner is only supported for HASH_DYNAMIC primary-key tables.");
    }
    return file_store_table;
}

}  // namespace

Result<std::unique_ptr<BucketAssigner>> BucketAssigner::CreateHashBucketAssigner(
    std::unique_ptr<WriteContext> context, int32_t num_channels, int32_t num_assigners,
    int32_t assign_id) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileStoreTable> file_store_table,
                           ResolveFileStoreTable(context));
    return file_store_table->NewHashBucketAssigner(std::move(context), num_channels, num_assigners,
                                                   assign_id);
}

Result<std::unique_ptr<BucketAssigner>> BucketAssigner::CreateSimpleHashBucketAssigner(
    std::unique_ptr<WriteContext> context, int32_t num_assigners, int32_t assign_id) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileStoreTable> file_store_table,
                           ResolveFileStoreTable(context));
    return file_store_table->NewSimpleHashBucketAssigner(std::move(context), num_assigners,
                                                         assign_id);
}

Status BucketAssigner::ComputeKeyHashes(ArrowArray* keys, ArrowSchema* key_schema,
                                        const std::shared_ptr<MemoryPool>& pool, int32_t* hashes) {
    ScopeGuard release_guard([keys, key_schema]() {
        if (keys != nullptr) {
            ArrowArrayRelease(keys);
        }
        if (key_schema != nullptr) {
            ArrowSchemaRelease(key_schema);
        }
    });
    if (keys == nullptr || key_schema == nullptr) {
        return Status::Invalid("keys and key_schema must not be null.");
    }
    if (pool == nullptr) {
        return Status::Invalid("MemoryPool must not be null.");
    }
    if (keys->length > 0 && hashes == nullptr) {
        return Status::Invalid("hashes must not be null.");
    }
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> imported,
                                      arrow::ImportArray(keys, key_schema));
    if (!imported || imported->type_id() != arrow::Type::STRUCT) {
        return Status::Invalid("keys must be an Arrow StructArray.");
    }
    auto struct_array = checked_pointer_cast<arrow::StructArray>(imported);
    return BinaryRowKeyHasher::ComputeHashes(struct_array, pool.get(), hashes);
}

Status InternalBucketAssigner::ValidateTopology(std::optional<int32_t> num_channels,
                                                int32_t num_assigners, int32_t assign_id) {
    if (num_channels.has_value() && *num_channels <= 0) {
        return Status::Invalid(
            fmt::format("num_channels must be positive, but was {}.", *num_channels));
    }
    if (num_assigners <= 0) {
        return Status::Invalid(
            fmt::format("num_assigners must be positive, but was {}.", num_assigners));
    }
    if (num_channels.has_value()) {
        if (assign_id < 0 || assign_id >= *num_channels) {
            return Status::Invalid(
                fmt::format("assign_id must be in [0, {}), but was {}.", *num_channels, assign_id));
        }
    } else if (assign_id < 0) {
        return Status::Invalid(
            fmt::format("assign_id must be non-negative, but was {}.", assign_id));
    }
    return Status::OK();
}

Result<std::unique_ptr<BucketAssigner>> InternalBucketAssigner::CreatePublicAssigner(
    std::unique_ptr<InternalBucketAssigner>&& internal_assigner,
    const std::shared_ptr<TableSchema>& table_schema,
    const std::shared_ptr<FileStorePathFactory>& path_factory,
    const std::shared_ptr<MemoryPool>& pool) {
    return DynamicBucketAssigner::Create(std::move(internal_assigner), table_schema, path_factory,
                                         pool);
}

}  // namespace paimon
