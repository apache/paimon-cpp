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

#include "paimon/common/global_index/key_serializer.h"

#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>
#include <vector>

#include "fmt/format.h"
#include "paimon/common/memory/memory_slice_input.h"
#include "paimon/common/memory/memory_slice_output.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/date_time_utils.h"
#include "paimon/common/utils/field_type_utils.h"
#include "paimon/common/utils/fields_comparator.h"
#include "paimon/common/utils/math.h"
#include "paimon/common/utils/preconditions.h"
#include "paimon/common/utils/var_length_int_utils.h"
#include "paimon/data/decimal.h"
#include "paimon/data/timestamp.h"
#include "paimon/status.h"
namespace paimon {
namespace {

Status ValidateExactLength(const MemorySlice& slice, const std::shared_ptr<arrow::DataType>& type,
                           int32_t expected_length) {
    if (slice.Length() != expected_length) {
        return Status::Invalid(
            fmt::format("Invalid serialized {} key length: expected {}, but found {}.",
                        type->ToString(), expected_length, slice.Length()));
    }
    return Status::OK();
}

Status ValidateNonCompactTimestamp(const MemorySlice& slice) {
    constexpr int32_t kMillisLength = sizeof(int64_t);
    constexpr int32_t kMinimumLength = kMillisLength + 1;
    // nano-of-millisecond is at most 999,999, which uses no more than three varint bytes.
    constexpr int32_t kMaximumNanosLength = 3;
    constexpr int32_t kMaximumLength = kMillisLength + kMaximumNanosLength;
    if (slice.Length() < kMinimumLength || slice.Length() > kMaximumLength) {
        return Status::Invalid(fmt::format(
            "Invalid serialized timestamp key length: expected between {} and {}, but found {}.",
            kMinimumLength, kMaximumLength, slice.Length()));
    }

    int32_t terminal_position = -1;
    for (int32_t position = kMillisLength; position < slice.Length(); ++position) {
        auto byte = static_cast<uint8_t>(slice.Data()[position]);
        if ((byte & 0x80) == 0) {
            terminal_position = position;
            break;
        }
    }
    if (terminal_position == -1) {
        return Status::Invalid("Serialized timestamp key contains an unterminated nanos varint.");
    }
    if (terminal_position != slice.Length() - 1) {
        return Status::Invalid("Serialized timestamp key contains trailing bytes.");
    }

    int32_t offset = kMillisLength;
    PAIMON_ASSIGN_OR_RAISE(int32_t nanos, VarLengthIntUtils::DecodeInt(slice.Data(), &offset));
    if (nanos > 999999) {
        return Status::Invalid(
            fmt::format("Serialized timestamp key has invalid nanos value {}.", nanos));
    }
    return Status::OK();
}

Status ValidateNonCompactDecimal(const MemorySlice& slice) {
    constexpr int32_t kMaximumLength = sizeof(Decimal::int128_t);
    if (slice.Length() < 1 || slice.Length() > kMaximumLength) {
        return Status::Invalid(fmt::format(
            "Invalid serialized decimal key length: expected between 1 and {}, but found {}.",
            kMaximumLength, slice.Length()));
    }
    if (slice.Length() == 1) {
        return Status::OK();
    }

    auto first = static_cast<uint8_t>(slice.Data()[0]);
    auto second = static_cast<uint8_t>(slice.Data()[1]);
    if ((first == 0 && (second & 0x80) == 0) || (first == 0xFF && (second & 0x80) != 0)) {
        return Status::Invalid("Serialized decimal key contains redundant sign-extension bytes.");
    }
    return Status::OK();
}

Status ValidateDecimal(const MemorySlice& slice,
                       const std::shared_ptr<arrow::Decimal128Type>& type) {
    arrow::Decimal128 value;
    if (Decimal::IsCompact(type->precision())) {
        PAIMON_RETURN_NOT_OK(ValidateExactLength(slice, type, sizeof(int64_t)));
        value = arrow::Decimal128(slice.ReadLong(0));
    } else {
        PAIMON_RETURN_NOT_OK(ValidateNonCompactDecimal(slice));
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(
            arrow::Decimal128 decoded,
            arrow::Decimal128::FromBigEndian(reinterpret_cast<const uint8_t*>(slice.Data()),
                                             slice.Length()));
        value = decoded;
    }
    if (!value.FitsInPrecision(type->precision())) {
        return Status::Invalid(
            fmt::format("Serialized decimal key does not fit precision {}.", type->precision()));
    }
    return Status::OK();
}

}  // namespace

Result<std::shared_ptr<KeySerializer>> KeySerializer::Create(
    const std::shared_ptr<arrow::DataType>& type, const std::shared_ptr<MemoryPool>& pool) {
    if (type == nullptr) {
        return Status::Invalid("Cannot create KeySerializer without a key type.");
    }
    if (pool == nullptr) {
        return Status::Invalid("Cannot create KeySerializer without a memory pool.");
    }
    switch (type->id()) {
        case arrow::Type::type::BOOL:
        case arrow::Type::type::INT8:
        case arrow::Type::type::INT16:
        case arrow::Type::type::INT32:
        case arrow::Type::type::INT64:
        case arrow::Type::type::DATE32:
        case arrow::Type::type::FLOAT:
        case arrow::Type::type::DOUBLE:
        case arrow::Type::type::STRING:
        case arrow::Type::type::TIMESTAMP:
        case arrow::Type::type::DECIMAL128:
            return std::shared_ptr<KeySerializer>(new KeySerializer(type, pool));
        default:
            return Status::Invalid(fmt::format("Data type {} is not supported by global index now.",
                                               type->ToString()));
    }
}

Result<std::shared_ptr<KeySerializer>> KeySerializer::CreateBinary(
    const std::shared_ptr<MemoryPool>& pool) {
    if (pool == nullptr) {
        return Status::Invalid("Cannot create KeySerializer without a memory pool.");
    }
    return std::shared_ptr<KeySerializer>(new KeySerializer(arrow::binary(), pool));
}

Result<std::shared_ptr<Bytes>> KeySerializer::Serialize(const Literal& literal) const {
    const std::shared_ptr<arrow::DataType>& type = type_;
    MemoryPool* pool = pool_.get();
    if (literal.IsNull()) {
        return Status::Invalid("cannot serialize null in KeySerializer");
    }
    switch (literal.GetType()) {
        case FieldType::BOOLEAN: {
            MemorySliceOutput output(1, pool);
            output.Reset();
            output.WriteValue<int8_t>(literal.GetValue<bool>() ? static_cast<int8_t>(1)
                                                               : static_cast<int8_t>(0));
            return output.ToSlice().CopyBytes(pool);
        }
        case FieldType::TINYINT: {
            MemorySliceOutput output(1, pool);
            output.Reset();
            output.WriteValue<int8_t>(literal.GetValue<int8_t>());
            return output.ToSlice().CopyBytes(pool);
        }
        case FieldType::SMALLINT: {
            MemorySliceOutput output(2, pool);
            output.Reset();
            output.WriteValue<int16_t>(literal.GetValue<int16_t>());
            return output.ToSlice().CopyBytes(pool);
        }
        case FieldType::INT:
        case FieldType::DATE: {
            MemorySliceOutput output(4, pool);
            output.Reset();
            output.WriteValue<int32_t>(literal.GetValue<int32_t>());
            return output.ToSlice().CopyBytes(pool);
        }
        case FieldType::BIGINT: {
            MemorySliceOutput output(8, pool);
            output.Reset();
            output.WriteValue<int64_t>(literal.GetValue<int64_t>());
            return output.ToSlice().CopyBytes(pool);
        }
        case FieldType::FLOAT: {
            MemorySliceOutput output(4, pool);
            output.Reset();
            output.WriteValue<int32_t>(CanonicalizeFloatToIntBits(literal.GetValue<float>()));
            return output.ToSlice().CopyBytes(pool);
        }
        case FieldType::DOUBLE: {
            MemorySliceOutput output(8, pool);
            output.Reset();
            output.WriteValue<int64_t>(CanonicalizeDoubleToLongBits(literal.GetValue<double>()));
            return output.ToSlice().CopyBytes(pool);
        }
        case FieldType::STRING:
        case FieldType::BINARY: {
            auto svalue = literal.GetValue<std::string>();
            std::shared_ptr<Bytes> bytes = Bytes::AllocateBytes(svalue, pool);
            return bytes;
        }
        case FieldType::TIMESTAMP: {
            if (!type || type->id() != arrow::Type::TIMESTAMP) {
                return Status::Invalid(
                    "timestamp type cannot cast to arrow::TimestampType in KeySerializer");
            }
            auto ts_type = checked_pointer_cast<arrow::TimestampType>(type);
            MemorySliceOutput output(8, pool);
            output.Reset();
            auto ts = literal.GetValue<Timestamp>();
            if (Timestamp::IsCompact(DateTimeUtils::GetPrecisionFromType(ts_type))) {
                output.WriteValue<int64_t>(ts.GetMillisecond());
            } else {
                output.WriteValue<int64_t>(ts.GetMillisecond());
                PAIMON_RETURN_NOT_OK(output.WriteVarLenInt(ts.GetNanoOfMillisecond()));
            }
            return output.ToSlice().CopyBytes(pool);
        }
        case FieldType::DECIMAL: {
            if (!type || type->id() != arrow::Type::DECIMAL128) {
                return Status::Invalid(
                    "decimal type cannot cast to arrow::Decimal128Type in KeySerializer");
            }
            auto decimal_type = checked_pointer_cast<arrow::Decimal128Type>(type);

            auto decimal = literal.GetValue<Decimal>();
            if (Decimal::IsCompact(decimal_type->precision())) {
                MemorySliceOutput output(8, pool);
                output.Reset();
                output.WriteValue<int64_t>(decimal.ToUnscaledLong());
                return output.ToSlice().CopyBytes(pool);
            } else {
                std::vector<char> decimal_bytes = decimal.ToUnscaledBytes();
                std::shared_ptr<Bytes> bytes = Bytes::AllocateBytes(decimal_bytes.size(), pool);
                memcpy(bytes->data(), decimal_bytes.data(), decimal_bytes.size());
                return bytes;
            }
        }
        default:
            return Status::Invalid(
                fmt::format("Not support serialize {} type in KeySerializer",
                            FieldTypeUtils::FieldTypeToString(literal.GetType())));
    }
}

Result<Literal> KeySerializer::Deserialize(const MemorySlice& slice) const {
    const std::shared_ptr<arrow::DataType>& type = type_;
    MemoryPool* pool = pool_.get();
    PAIMON_RETURN_NOT_OK(ValidateSerializedKey(slice));
    switch (type->id()) {
        case arrow::Type::type::BOOL:
            return Literal(slice.ReadByte(0) == 1 ? true : false);
        case arrow::Type::type::INT8:
            return Literal(slice.ReadByte(0));
        case arrow::Type::type::INT16:
            return Literal(slice.ReadShort(0));
        case arrow::Type::type::INT32:
            return Literal(slice.ReadInt(0));
        case arrow::Type::type::DATE32:
            return Literal(FieldType::DATE, slice.ReadInt(0));
        case arrow::Type::type::INT64:
            return Literal(slice.ReadLong(0));
        case arrow::Type::type::FLOAT: {
            int32_t ivalue = slice.ReadInt(0);
            float fvalue;
            memcpy(&fvalue, &ivalue, sizeof(fvalue));
            return Literal(fvalue);
        }
        case arrow::Type::type::DOUBLE: {
            int64_t ivalue = slice.ReadLong(0);
            double dvalue;
            memcpy(&dvalue, &ivalue, sizeof(dvalue));
            return Literal(dvalue);
        }
        case arrow::Type::type::STRING: {
            auto bytes = slice.CopyBytes(pool);
            return Literal(FieldType::STRING, bytes->data(), bytes->size());
        }
        case arrow::Type::type::BINARY:
        case arrow::Type::type::FIXED_SIZE_BINARY: {
            auto bytes = slice.CopyBytes(pool);
            return Literal(FieldType::BINARY, bytes->data(), bytes->size());
        }
        case arrow::Type::type::TIMESTAMP: {
            auto ts_type = checked_pointer_cast<arrow::TimestampType>(type);
            if (Timestamp::IsCompact(DateTimeUtils::GetPrecisionFromType(ts_type))) {
                return Literal(Timestamp::FromEpochMillis(slice.ReadLong(0)));
            } else {
                auto input = slice.ToInput();
                int64_t millis = input.ReadLong();
                PAIMON_ASSIGN_OR_RAISE(int32_t nanos, input.ReadVarLenInt());
                return Literal(Timestamp(millis, nanos));
            }
        }
        case arrow::Type::type::DECIMAL128: {
            auto decimal_type = checked_pointer_cast<arrow::Decimal128Type>(type);
            if (Decimal::IsCompact(decimal_type->precision())) {
                return Literal(Decimal::FromUnscaledLong(
                    slice.ReadLong(0), decimal_type->precision(), decimal_type->scale()));
            } else {
                auto bytes = slice.CopyBytes(pool);
                return Literal(Decimal::FromUnscaledBytes(decimal_type->precision(),
                                                          decimal_type->scale(), bytes.get()));
            }
        }
        default:
            return Status::Invalid(
                fmt::format("Not support deserialize {} type in KeySerializer", type->ToString()));
    }
}

Status KeySerializer::ValidateSerializedKey(const MemorySlice& slice) const {
    const std::shared_ptr<arrow::DataType>& type = type_;
    switch (type->id()) {
        case arrow::Type::type::BOOL: {
            PAIMON_RETURN_NOT_OK(ValidateExactLength(slice, type, sizeof(int8_t)));
            auto value = static_cast<uint8_t>(slice.Data()[0]);
            if (value > 1) {
                return Status::Invalid(
                    fmt::format("Invalid serialized boolean key value {}.", value));
            }
            return Status::OK();
        }
        case arrow::Type::type::INT8:
            return ValidateExactLength(slice, type, sizeof(int8_t));
        case arrow::Type::type::INT16:
            return ValidateExactLength(slice, type, sizeof(int16_t));
        case arrow::Type::type::INT32:
        case arrow::Type::type::DATE32:
        case arrow::Type::type::FLOAT:
            return ValidateExactLength(slice, type, sizeof(int32_t));
        case arrow::Type::type::INT64:
        case arrow::Type::type::DOUBLE:
            return ValidateExactLength(slice, type, sizeof(int64_t));
        case arrow::Type::type::STRING:
        case arrow::Type::type::BINARY:
        case arrow::Type::type::FIXED_SIZE_BINARY:
            return Status::OK();
        case arrow::Type::type::TIMESTAMP: {
            auto timestamp_type = checked_pointer_cast<arrow::TimestampType>(type);
            if (Timestamp::IsCompact(DateTimeUtils::GetPrecisionFromType(timestamp_type))) {
                return ValidateExactLength(slice, type, sizeof(int64_t));
            }
            return ValidateNonCompactTimestamp(slice);
        }
        case arrow::Type::type::DECIMAL128: {
            auto decimal_type = checked_pointer_cast<arrow::Decimal128Type>(type);
            return ValidateDecimal(slice, decimal_type);
        }
        default:
            return Status::Invalid(fmt::format(
                "Not support validate serialized {} type in KeySerializer", type->ToString()));
    }
}

MemorySlice::SliceComparator KeySerializer::CreateComparator() const {
    const std::shared_ptr<arrow::DataType>& type = type_;
    const std::shared_ptr<MemoryPool>& pool = pool_;
    // Fast paths for integer and string types: direct value comparison without Literal
    // deserialization, avoiding heap allocations entirely.
    switch (type->id()) {
        case arrow::Type::type::STRING:
        case arrow::Type::type::BINARY:
        case arrow::Type::type::FIXED_SIZE_BINARY:
            return [](const MemorySlice& a, const MemorySlice& b) -> Result<int32_t> {
                std::string_view sv_a = a.ReadStringView();
                std::string_view sv_b = b.ReadStringView();
                int32_t cmp = sv_a.compare(sv_b);
                return cmp == 0 ? 0 : (cmp > 0 ? 1 : -1);
            };
        case arrow::Type::type::BOOL:
        case arrow::Type::type::INT8:
            return [](const MemorySlice& a, const MemorySlice& b) -> Result<int32_t> {
                int8_t va = a.ReadByte(0);
                int8_t vb = b.ReadByte(0);
                return (va < vb) ? -1 : (va > vb ? 1 : 0);
            };
        case arrow::Type::type::INT16:
            return [](const MemorySlice& a, const MemorySlice& b) -> Result<int32_t> {
                int16_t va = a.ReadShort(0);
                int16_t vb = b.ReadShort(0);
                return (va < vb) ? -1 : (va > vb ? 1 : 0);
            };
        case arrow::Type::type::INT32:
        case arrow::Type::type::DATE32:
            return [](const MemorySlice& a, const MemorySlice& b) -> Result<int32_t> {
                int32_t va = a.ReadInt(0);
                int32_t vb = b.ReadInt(0);
                return (va < vb) ? -1 : (va > vb ? 1 : 0);
            };
        case arrow::Type::type::INT64:
            return [](const MemorySlice& a, const MemorySlice& b) -> Result<int32_t> {
                int64_t va = a.ReadLong(0);
                int64_t vb = b.ReadLong(0);
                return (va < vb) ? -1 : (va > vb ? 1 : 0);
            };
        case arrow::Type::type::FLOAT:
            return [](const MemorySlice& a, const MemorySlice& b) -> Result<int32_t> {
                int32_t ia = a.ReadInt(0);
                int32_t ib = b.ReadInt(0);
                float fa, fb;
                memcpy(&fa, &ia, sizeof(float));
                memcpy(&fb, &ib, sizeof(float));
                return FieldsComparator::CompareFloatingPoint(fa, fb);
            };
        case arrow::Type::type::DOUBLE:
            return [](const MemorySlice& a, const MemorySlice& b) -> Result<int32_t> {
                int64_t ia = a.ReadLong(0);
                int64_t ib = b.ReadLong(0);
                double da, db;
                memcpy(&da, &ia, sizeof(double));
                memcpy(&db, &ib, sizeof(double));
                return FieldsComparator::CompareFloatingPoint(da, db);
            };
        default:
            break;
    }

    // Fallback for complex types (TIMESTAMP, DECIMAL, etc.):
    // deserialize to Literal and compare.
    return
        [pool = pool, type = type](const MemorySlice& a, const MemorySlice& b) -> Result<int32_t> {
            KeySerializer serializer(type, pool);
            PAIMON_ASSIGN_OR_RAISE(Literal la, serializer.Deserialize(a));
            PAIMON_ASSIGN_OR_RAISE(Literal lb, serializer.Deserialize(b));
            return la.CompareTo(lb);
        };
}
}  // namespace paimon
