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

#include "paimon/core/bucket/binary_row_key_hasher.h"

#include <limits>
#include <optional>
#include <string_view>
#include <utility>

#include "arrow/api.h"
#include "arrow/array/array_binary.h"
#include "arrow/array/array_decimal.h"
#include "arrow/array/array_nested.h"
#include "arrow/array/array_primitive.h"
#include "arrow/util/decimal.h"
#include "fmt/format.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/data/binary_row_writer.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/date_time_utils.h"
#include "paimon/data/decimal.h"
#include "paimon/data/timestamp.h"
#include "paimon/status.h"

namespace paimon {

Result<BinaryRowKeyHasher::FieldWriter> BinaryRowKeyHasher::MakeFieldWriter(
    int32_t col_id, const std::shared_ptr<arrow::Array>& field) {
    switch (field->type()->id()) {
        case arrow::Type::type::BOOL: {
            const auto* typed_array = checked_cast<const arrow::BooleanArray*>(field.get());
            return FieldWriter([col_id, typed_array](int32_t row_id, BinaryRowWriter* row_writer) {
                if (typed_array->IsNull(row_id)) {
                    row_writer->SetNullAt(col_id);
                    return;
                }
                row_writer->WriteBoolean(col_id, typed_array->Value(row_id));
            });
        }
        case arrow::Type::type::INT8: {
            const auto* typed_array = checked_cast<const arrow::Int8Array*>(field.get());
            return FieldWriter([col_id, typed_array](int32_t row_id, BinaryRowWriter* row_writer) {
                if (typed_array->IsNull(row_id)) {
                    row_writer->SetNullAt(col_id);
                    return;
                }
                row_writer->WriteByte(col_id, typed_array->Value(row_id));
            });
        }
        case arrow::Type::type::INT16: {
            const auto* typed_array = checked_cast<const arrow::Int16Array*>(field.get());
            return FieldWriter([col_id, typed_array](int32_t row_id, BinaryRowWriter* row_writer) {
                if (typed_array->IsNull(row_id)) {
                    row_writer->SetNullAt(col_id);
                    return;
                }
                row_writer->WriteShort(col_id, typed_array->Value(row_id));
            });
        }
        case arrow::Type::type::INT32: {
            const auto* typed_array = checked_cast<const arrow::Int32Array*>(field.get());
            return FieldWriter([col_id, typed_array](int32_t row_id, BinaryRowWriter* row_writer) {
                if (typed_array->IsNull(row_id)) {
                    row_writer->SetNullAt(col_id);
                    return;
                }
                row_writer->WriteInt(col_id, typed_array->Value(row_id));
            });
        }
        case arrow::Type::type::INT64: {
            const auto* typed_array = checked_cast<const arrow::Int64Array*>(field.get());
            return FieldWriter([col_id, typed_array](int32_t row_id, BinaryRowWriter* row_writer) {
                if (typed_array->IsNull(row_id)) {
                    row_writer->SetNullAt(col_id);
                    return;
                }
                row_writer->WriteLong(col_id, typed_array->Value(row_id));
            });
        }
        case arrow::Type::type::FLOAT: {
            const auto* typed_array = checked_cast<const arrow::FloatArray*>(field.get());
            return FieldWriter([col_id, typed_array](int32_t row_id, BinaryRowWriter* row_writer) {
                if (typed_array->IsNull(row_id)) {
                    row_writer->SetNullAt(col_id);
                    return;
                }
                row_writer->WriteFloat(col_id, typed_array->Value(row_id));
            });
        }
        case arrow::Type::type::DOUBLE: {
            const auto* typed_array = checked_cast<const arrow::DoubleArray*>(field.get());
            return FieldWriter([col_id, typed_array](int32_t row_id, BinaryRowWriter* row_writer) {
                if (typed_array->IsNull(row_id)) {
                    row_writer->SetNullAt(col_id);
                    return;
                }
                row_writer->WriteDouble(col_id, typed_array->Value(row_id));
            });
        }
        case arrow::Type::type::DATE32: {
            const auto* typed_array = checked_cast<const arrow::Date32Array*>(field.get());
            return FieldWriter([col_id, typed_array](int32_t row_id, BinaryRowWriter* row_writer) {
                if (typed_array->IsNull(row_id)) {
                    row_writer->SetNullAt(col_id);
                    return;
                }
                row_writer->WriteInt(col_id, typed_array->Value(row_id));
            });
        }
        case arrow::Type::type::TIME32: {
            if (checked_cast<const arrow::Time32Type&>(*field->type()).unit() !=
                arrow::TimeUnit::MILLI) {
                return Status::Invalid(
                    fmt::format("Only millisecond TIME is supported as a bucket key: {}",
                                field->type()->ToString()));
            }
            const auto* typed_array = checked_cast<const arrow::Time32Array*>(field.get());
            return FieldWriter([col_id, typed_array](int32_t row_id, BinaryRowWriter* row_writer) {
                if (typed_array->IsNull(row_id)) {
                    row_writer->SetNullAt(col_id);
                    return;
                }
                row_writer->WriteInt(col_id, typed_array->Value(row_id));
            });
        }
        case arrow::Type::type::STRING: {
            const auto* typed_array = checked_cast<const arrow::StringArray*>(field.get());
            return FieldWriter([col_id, typed_array](int32_t row_id, BinaryRowWriter* row_writer) {
                if (typed_array->IsNull(row_id)) {
                    row_writer->SetNullAt(col_id);
                    return;
                }
                std::string_view value = typed_array->GetView(row_id);
                row_writer->WriteStringView(col_id, value);
            });
        }
        case arrow::Type::type::BINARY: {
            const auto* typed_array = checked_cast<const arrow::BinaryArray*>(field.get());
            return FieldWriter([col_id, typed_array](int32_t row_id, BinaryRowWriter* row_writer) {
                if (typed_array->IsNull(row_id)) {
                    row_writer->SetNullAt(col_id);
                    return;
                }
                std::string_view value = typed_array->GetView(row_id);
                row_writer->WriteStringView(col_id, value);
            });
        }
        case arrow::Type::type::TIMESTAMP: {
            auto timestamp_type = checked_pointer_cast<arrow::TimestampType>(field->type());
            int32_t precision = DateTimeUtils::GetPrecisionFromType(timestamp_type);
            DateTimeUtils::TimeType time_type =
                DateTimeUtils::GetTimeTypeFromArrowType(timestamp_type);
            const auto* typed_array = checked_cast<const arrow::TimestampArray*>(field.get());
            return FieldWriter([typed_array, col_id, precision, time_type](
                                   int32_t row_id, BinaryRowWriter* row_writer) {
                if (typed_array->IsNull(row_id)) {
                    if (!Timestamp::IsCompact(precision)) {
                        row_writer->WriteTimestamp(col_id, std::nullopt, precision);
                    } else {
                        row_writer->SetNullAt(col_id);
                    }
                    return;
                }
                int64_t ts_value = typed_array->Value(row_id);
                auto [milli, nano] = DateTimeUtils::TimestampConverter(
                    ts_value, time_type, DateTimeUtils::TimeType::MILLISECOND,
                    DateTimeUtils::TimeType::NANOSECOND);
                row_writer->WriteTimestamp(col_id, Timestamp(milli, nano), precision);
            });
        }
        case arrow::Type::type::DECIMAL128: {
            const auto* decimal_type =
                checked_cast<const arrow::Decimal128Type*>(field->type().get());
            int32_t precision = decimal_type->precision();
            int32_t scale = decimal_type->scale();
            const auto* typed_array = checked_cast<const arrow::Decimal128Array*>(field.get());
            return FieldWriter([col_id, typed_array, precision, scale](
                                   int32_t row_id, BinaryRowWriter* row_writer) {
                if (typed_array->IsNull(row_id)) {
                    if (!Decimal::IsCompact(precision)) {
                        row_writer->WriteDecimal(col_id, std::nullopt, precision);
                    } else {
                        row_writer->SetNullAt(col_id);
                    }
                    return;
                }
                arrow::Decimal128 decimal128(typed_array->GetValue(row_id));
                Decimal decimal(precision, scale,
                                static_cast<Decimal::int128_t>(
                                    (static_cast<Decimal::uint128_t>(
                                         static_cast<uint64_t>(decimal128.high_bits()))
                                     << 64) |
                                    decimal128.low_bits()));
                row_writer->WriteDecimal(col_id, decimal, precision);
            });
        }
        default:
            return Status::Invalid(
                fmt::format("type {} not support in write bucket row", field->type()->ToString()));
    }
}

namespace {

Status EncodeAndHashRows(int32_t num_rows,
                         const std::vector<BinaryRowKeyHasher::FieldWriter>& write_functions,
                         MemoryPool* pool, int32_t* hashes) {
    if (num_rows == 0) {
        return Status::OK();
    }
    const auto num_fields = static_cast<int32_t>(write_functions.size());
    if (num_fields == 0) {
        const int32_t empty_hash = BinaryRow::EmptyRow().HashCode();
        for (int32_t row = 0; row < num_rows; ++row) {
            hashes[row] = empty_hash;
        }
        return Status::OK();
    }
    BinaryRow key_row(num_fields);
    BinaryRowWriter row_writer(&key_row, /*initial_size=*/1024, pool);
    for (int32_t row = 0; row < num_rows; ++row) {
        row_writer.Reset();
        for (int32_t col = 0; col < num_fields; ++col) {
            write_functions[col](row, &row_writer);
        }
        row_writer.Complete();
        hashes[row] = key_row.HashCode();
    }
    return Status::OK();
}

}  // namespace

Result<std::vector<int32_t>> BinaryRowKeyHasher::ComputeHashes(
    const std::shared_ptr<arrow::StructArray>& struct_array,
    const std::vector<std::string>& key_field_names, MemoryPool* pool) {
    if (struct_array == nullptr) {
        return Status::Invalid("StructArray must not be null.");
    }
    if (pool == nullptr) {
        return Status::Invalid("MemoryPool must not be null.");
    }
    if (key_field_names.empty()) {
        return Status::Invalid("Dynamic bucket key fields must not be empty.");
    }

    const auto num_fields = static_cast<int32_t>(key_field_names.size());
    std::vector<FieldWriter> write_functions;
    write_functions.reserve(num_fields);
    for (int32_t col = 0; col < num_fields; ++col) {
        std::shared_ptr<arrow::Array> field = struct_array->GetFieldByName(key_field_names[col]);
        if (field == nullptr) {
            return Status::Invalid(fmt::format("Cannot find primary key field '{}' in RecordBatch.",
                                               key_field_names[col]));
        }
        PAIMON_ASSIGN_OR_RAISE(FieldWriter write_func, MakeFieldWriter(col, field));
        write_functions.push_back(std::move(write_func));
    }

    if (struct_array->length() < 0 ||
        struct_array->length() > std::numeric_limits<int32_t>::max()) {
        return Status::Invalid(fmt::format(
            "RecordBatch row count {} exceeds supported int32 range.", struct_array->length()));
    }
    const auto num_rows = static_cast<int32_t>(struct_array->length());
    std::vector<int32_t> hashes(static_cast<size_t>(num_rows));
    PAIMON_RETURN_NOT_OK(EncodeAndHashRows(num_rows, write_functions, pool, hashes.data()));
    return hashes;
}

Status BinaryRowKeyHasher::ComputeHashes(const std::shared_ptr<arrow::StructArray>& struct_array,
                                         MemoryPool* pool, int32_t* hashes) {
    if (struct_array == nullptr) {
        return Status::Invalid("StructArray must not be null.");
    }
    if (pool == nullptr) {
        return Status::Invalid("MemoryPool must not be null.");
    }
    if (struct_array->length() < 0 ||
        struct_array->length() > std::numeric_limits<int32_t>::max()) {
        return Status::Invalid(fmt::format("Key array row count {} exceeds supported int32 range.",
                                           struct_array->length()));
    }
    const auto num_rows = static_cast<int32_t>(struct_array->length());
    if (num_rows > 0 && hashes == nullptr) {
        return Status::Invalid("hashes must not be null.");
    }
    const int32_t num_fields = struct_array->num_fields();
    std::vector<FieldWriter> write_functions;
    write_functions.reserve(num_fields);
    for (int32_t col = 0; col < num_fields; ++col) {
        PAIMON_ASSIGN_OR_RAISE(FieldWriter write_func,
                               MakeFieldWriter(col, struct_array->field(col)));
        write_functions.push_back(std::move(write_func));
    }
    return EncodeAndHashRows(num_rows, write_functions, pool, hashes);
}

}  // namespace paimon
