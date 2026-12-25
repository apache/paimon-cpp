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

#include "paimon/bucket/bucket_id_calculator.h"

#include <cstring>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/array/array_base.h"
#include "arrow/array/array_nested.h"
#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/data/binary_row_writer.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/bucket/binary_row_key_hasher.h"
#include "paimon/core/bucket/bucket_function.h"
#include "paimon/core/bucket/default_bucket_function.h"
#include "paimon/core/bucket/hive_bucket_function.h"
#include "paimon/core/bucket/mod_bucket_function.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/result.h"

namespace paimon {

BucketIdCalculator::BucketIdCalculator(int32_t num_buckets,
                                       std::unique_ptr<BucketFunction> bucket_function,
                                       const std::shared_ptr<MemoryPool>& pool)
    : num_buckets_(num_buckets), bucket_function_(std::move(bucket_function)), pool_(pool) {}

BucketIdCalculator::~BucketIdCalculator() = default;

Result<std::unique_ptr<BucketIdCalculator>> BucketIdCalculator::Create(
    bool is_pk_table, int32_t num_buckets, const std::shared_ptr<MemoryPool>& pool) {
    return Create(is_pk_table, num_buckets, std::make_unique<DefaultBucketFunction>(), pool);
}

Result<std::unique_ptr<BucketIdCalculator>> BucketIdCalculator::Create(
    bool is_pk_table, int32_t num_buckets, std::unique_ptr<BucketFunction> bucket_function,
    const std::shared_ptr<MemoryPool>& pool) {
    if (num_buckets == 0 || num_buckets < -2) {
        return Status::Invalid("num buckets must be -1 or -2 or greater than 0");
    }
    if (is_pk_table && num_buckets == -1) {
        return Status::Invalid(
            "DynamicBucketMode or CrossPartitionBucketMode cannot calculate bucket id in "
            "primary key table");
    }
    if (!is_pk_table && num_buckets == -2) {
        return Status::Invalid("Append table not support PostponeBucketMode");
    }
    return std::unique_ptr<BucketIdCalculator>(
        new BucketIdCalculator(num_buckets, std::move(bucket_function), pool));
}

Result<std::unique_ptr<BucketIdCalculator>> BucketIdCalculator::CreateMod(
    bool is_pk_table, int32_t num_buckets, FieldType bucket_key_type,
    const std::shared_ptr<MemoryPool>& pool) {
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ModBucketFunction> mod_func,
                           ModBucketFunction::Create(bucket_key_type));
    return Create(is_pk_table, num_buckets, std::move(mod_func), pool);
}

Result<std::unique_ptr<BucketIdCalculator>> BucketIdCalculator::CreateHive(
    bool is_pk_table, int32_t num_buckets, const std::vector<HiveFieldInfo>& field_infos,
    const std::shared_ptr<MemoryPool>& pool) {
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<HiveBucketFunction> hive_func,
                           HiveBucketFunction::Create(field_infos));
    return Create(is_pk_table, num_buckets, std::move(hive_func), pool);
}

Status BucketIdCalculator::CalculateBucketIds(ArrowArray* bucket_keys, ArrowSchema* bucket_schema,
                                              int32_t* bucket_ids) const {
    ScopeGuard guard([bucket_keys, bucket_schema]() {
        ArrowArrayRelease(bucket_keys);
        ArrowSchemaRelease(bucket_schema);
    });
    if (num_buckets_ == -1 || num_buckets_ == 1) {
        memset(bucket_ids, 0, bucket_keys->length * sizeof(int32_t));
        return Status::OK();
    }
    if (num_buckets_ == -2) {
        for (int32_t i = 0; i < bucket_keys->length; i++) {
            bucket_ids[i] = -2;
        }
        return Status::OK();
    }

    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Array> bucket_array,
                                      arrow::ImportArray(bucket_keys, bucket_schema));
    if (!bucket_array || bucket_array->type_id() != arrow::Type::STRUCT) {
        return Status::Invalid("bucket keys is not a struct array");
    }
    const auto* struct_array = checked_cast<const arrow::StructArray*>(bucket_array.get());
    std::vector<BinaryRowKeyHasher::FieldWriter> write_functions;
    int32_t num_fields = struct_array->num_fields();
    write_functions.reserve(num_fields);
    for (int32_t col = 0; col < num_fields; col++) {
        PAIMON_ASSIGN_OR_RAISE(BinaryRowKeyHasher::FieldWriter write_func,
                               BinaryRowKeyHasher::MakeFieldWriter(col, struct_array->field(col)));
        write_functions.push_back(std::move(write_func));
    }

    BinaryRow bucket_row(num_fields);
    BinaryRowWriter row_writer(&bucket_row, /*initial_size=*/1024, pool_.get());
    for (int32_t row = 0; row < struct_array->length(); row++) {
        row_writer.Reset();
        for (int32_t col = 0; col < num_fields; col++) {
            write_functions[col](row, &row_writer);
        }
        row_writer.Complete();
        bucket_ids[row] = bucket_function_->Bucket(bucket_row, num_buckets_);
    }
    guard.Release();
    return Status::OK();
}

}  // namespace paimon
