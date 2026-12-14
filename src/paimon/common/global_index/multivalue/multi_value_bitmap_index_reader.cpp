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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "paimon/common/global_index/multivalue/multi_value_bitmap_index_reader.h"

#include <cstring>
#include <unordered_set>
#include <utility>

#include "arrow/util/decimal.h"
#include "fmt/format.h"
#include "paimon/common/global_index/key_serializer.h"
#include "paimon/common/global_index/multivalue/multi_value_index_file_meta.h"
#include "paimon/common/global_index/sorted_index_file_meta.h"
#include "paimon/common/memory/memory_slice.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/data/decimal.h"
#include "paimon/global_index/bitmap_global_index_result.h"
#include "paimon/utils/roaring_bitmap64.h"

namespace paimon {
namespace {

std::shared_ptr<GlobalIndexResult> EmptyResult() {
    return std::make_shared<BitmapGlobalIndexResult>(RoaringBitmap64());
}

std::shared_ptr<GlobalIndexResult> UnsupportedResult() {
    return std::shared_ptr<GlobalIndexResult>(nullptr);
}

void WriteBigEndianInt32(char* data, int32_t value) {
    auto uval = static_cast<uint32_t>(value);
    data[0] = static_cast<char>((uval >> 24) & 0xFF);
    data[1] = static_cast<char>((uval >> 16) & 0xFF);
    data[2] = static_cast<char>((uval >> 8) & 0xFF);
    data[3] = static_cast<char>(uval & 0xFF);
}

}  // namespace

Result<std::shared_ptr<KeySerializer>> MultiValueBitmapIndexReader::CreateChildSerializer(
    const std::shared_ptr<arrow::DataType>& child_type, const std::shared_ptr<MemoryPool>& pool) {
    if (child_type == nullptr) {
        return Status::Invalid("Cannot create multivalue child serializer without a data type.");
    }
    if (child_type->id() == arrow::Type::BINARY ||
        child_type->id() == arrow::Type::FIXED_SIZE_BINARY) {
        return KeySerializer::CreateBinary(pool);
    }
    return KeySerializer::Create(child_type, pool);
}

Result<std::shared_ptr<Bytes>> MultiValueBitmapIndexReader::EncodeFieldKey(
    int32_t field_id, const KeySerializer& serializer, const Literal& value, MemoryPool* pool) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Bytes> child_bytes, serializer.Serialize(value));
    std::shared_ptr<Bytes> encoded =
        Bytes::AllocateBytes(sizeof(int32_t) + child_bytes->size(), pool);
    WriteBigEndianInt32(encoded->data(), field_id);
    if (child_bytes->size() > 0) {
        std::memcpy(encoded->data() + sizeof(int32_t), child_bytes->data(), child_bytes->size());
    }
    return encoded;
}

bool MultiValueBitmapIndexReader::SupportsArrayField(Function::Type function_type,
                                                     const std::vector<Literal>& literals) {
    if (function_type == Function::Type::ARRAY_CONTAINS) {
        return literals.size() == 1;
    }
    if (function_type == Function::Type::ARRAYS_OVERLAP) {
        return true;
    }
    if (function_type == Function::Type::ARRAY_CONTAINS_ALL) {
        return !literals.empty();
    }
    return false;
}

Result<std::shared_ptr<MultiValueBitmapIndexReader>> MultiValueBitmapIndexReader::Create(
    const std::shared_ptr<GlobalIndexFileReader>& file_reader,
    const std::vector<GlobalIndexIOMeta>& files,
    const std::shared_ptr<arrow::DataType>& element_type, int64_t fallback_scan_max_size,
    int64_t total_row_count, const std::shared_ptr<MemoryPool>& pool,
    const std::shared_ptr<Executor>& executor) {
    if (file_reader == nullptr || element_type == nullptr || pool == nullptr) {
        return Status::Invalid(
            "Cannot create MultiValueBitmapIndexReader without file reader, element type, and "
            "memory pool.");
    }

    const bool is_row_array = element_type->id() == arrow::Type::STRUCT;
    std::map<int32_t, std::shared_ptr<arrow::DataType>> child_types;
    std::set<int32_t> indexed_children;
    std::vector<GlobalIndexIOMeta> reader_files;
    std::shared_ptr<KeySerializer> key_serializer;

    if (is_row_array) {
        const auto& struct_type = checked_cast<const arrow::StructType&>(*element_type);
        for (const auto& arrow_field : struct_type.fields()) {
            if (!arrow_field->HasMetadata() || !arrow_field->metadata()) {
                return Status::Invalid(fmt::format("Child field '{}' is missing metadata with '{}'",
                                                   arrow_field->name(), DataField::FIELD_ID));
            }
            auto id_result = arrow_field->metadata()->Get(DataField::FIELD_ID);
            if (!id_result.ok()) {
                return Status::Invalid(fmt::format("Child field '{}' is missing '{}' metadata",
                                                   arrow_field->name(), DataField::FIELD_ID));
            }
            std::optional<int32_t> field_id = StringUtils::StringToValue<int32_t>(*id_result);
            if (!field_id.has_value()) {
                return Status::Invalid(
                    fmt::format("Child field '{}' has invalid '{}' metadata: '{}'",
                                arrow_field->name(), DataField::FIELD_ID, *id_result));
            }
            child_types.emplace(field_id.value(), arrow_field->type());
        }

        reader_files.reserve(files.size());
        bool first_file = true;
        for (const auto& file : files) {
            PAIMON_ASSIGN_OR_RAISE(MultiValueIndexFileMeta meta,
                                   MultiValueIndexFileMeta::Deserialize(file.metadata, pool.get()));
            std::set<int32_t> current(meta.IndexedChildFieldIds().begin(),
                                      meta.IndexedChildFieldIds().end());
            if (first_file) {
                indexed_children = std::move(current);
                first_file = false;
            } else {
                std::set<int32_t> intersection;
                for (int32_t id : indexed_children) {
                    if (current.count(id) > 0) {
                        intersection.insert(id);
                    }
                }
                indexed_children = std::move(intersection);
            }
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<SortedIndexFileMeta> sorted_meta,
                                   SortedIndexFileMeta::Deserialize(meta.Bounds(), pool.get()));
            if (sorted_meta->FirstKey() == nullptr && sorted_meta->LastKey() == nullptr &&
                !sorted_meta->HasNulls()) {
                continue;
            }
            reader_files.emplace_back(file.file_path, file.file_size, file.row_count,
                                      meta.Bounds());
        }
        PAIMON_ASSIGN_OR_RAISE(key_serializer, KeySerializer::CreateBinary(pool));
    } else {
        reader_files.reserve(files.size());
        for (const auto& file : files) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<SortedIndexFileMeta> sorted_meta,
                                   SortedIndexFileMeta::Deserialize(file.metadata, pool.get()));
            if (sorted_meta->FirstKey() == nullptr && sorted_meta->LastKey() == nullptr &&
                !sorted_meta->HasNulls()) {
                continue;
            }
            reader_files.push_back(file);
        }
        PAIMON_ASSIGN_OR_RAISE(key_serializer, CreateChildSerializer(element_type, pool));
    }

    std::shared_ptr<LazyFilteredBitmapReader> bitmap_reader;
    if (!reader_files.empty()) {
        PAIMON_ASSIGN_OR_RAISE(
            bitmap_reader, LazyFilteredBitmapReader::Create(file_reader, reader_files,
                                                            key_serializer, fallback_scan_max_size,
                                                            total_row_count, pool, executor));
    }

    return std::shared_ptr<MultiValueBitmapIndexReader>(new MultiValueBitmapIndexReader(
        std::move(key_serializer), std::move(bitmap_reader), is_row_array, std::move(child_types),
        std::move(indexed_children), pool));
}

MultiValueBitmapIndexReader::MultiValueBitmapIndexReader(
    std::shared_ptr<KeySerializer> key_serializer,
    std::shared_ptr<LazyFilteredBitmapReader> bitmap_reader, bool is_row_array,
    std::map<int32_t, std::shared_ptr<arrow::DataType>> child_types,
    std::set<int32_t> indexed_children, std::shared_ptr<MemoryPool> pool)
    : key_serializer_(std::move(key_serializer)),
      bitmap_reader_(std::move(bitmap_reader)),
      is_row_array_(is_row_array),
      child_types_(std::move(child_types)),
      indexed_children_(std::move(indexed_children)),
      pool_(std::move(pool)) {}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitIsNotNull() {
    return UnsupportedResult();
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitIsNull() {
    return UnsupportedResult();
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitEqual(
    const Literal& /*literal*/) {
    return UnsupportedResult();
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitNotEqual(
    const Literal& /*literal*/) {
    return UnsupportedResult();
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitLessThan(
    const Literal& /*literal*/) {
    return UnsupportedResult();
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitLessOrEqual(
    const Literal& /*literal*/) {
    return UnsupportedResult();
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitGreaterThan(
    const Literal& /*literal*/) {
    return UnsupportedResult();
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitGreaterOrEqual(
    const Literal& /*literal*/) {
    return UnsupportedResult();
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitIn(
    const std::vector<Literal>& /*literals*/) {
    return UnsupportedResult();
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitNotIn(
    const std::vector<Literal>& /*literals*/) {
    return UnsupportedResult();
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitStartsWith(
    const Literal& /*prefix*/) {
    return UnsupportedResult();
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitEndsWith(
    const Literal& /*suffix*/) {
    return UnsupportedResult();
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitContains(
    const Literal& /*literal*/) {
    return UnsupportedResult();
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitLike(
    const Literal& /*literal*/) {
    return UnsupportedResult();
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitArrayContains(
    const Literal& literal) {
    if (is_row_array_) {
        return UnsupportedResult();
    }
    if (literal.IsNull()) {
        return EmptyResult();
    }
    if (!bitmap_reader_) {
        return EmptyResult();
    }
    return bitmap_reader_->VisitEqual(literal);
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitArraysOverlap(
    const std::vector<Literal>& literals) {
    if (is_row_array_) {
        return UnsupportedResult();
    }
    std::vector<Literal> non_null;
    non_null.reserve(literals.size());
    for (const Literal& literal : literals) {
        if (!literal.IsNull()) {
            non_null.push_back(literal);
        }
    }
    if (non_null.empty()) {
        return EmptyResult();
    }
    if (!bitmap_reader_) {
        return EmptyResult();
    }
    if (non_null.size() == 1) {
        return bitmap_reader_->VisitEqual(non_null[0]);
    }
    return bitmap_reader_->VisitIn(non_null);
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitArrayContainsAll(
    const std::vector<Literal>& literals) {
    if (is_row_array_ || literals.empty()) {
        return UnsupportedResult();
    }
    std::unordered_set<std::string> seen;
    std::vector<Literal> distinct_literals;
    distinct_literals.reserve(literals.size());
    for (const Literal& literal : literals) {
        if (literal.IsNull()) {
            return EmptyResult();
        }
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Bytes> serialized,
                               key_serializer_->Serialize(literal));
        std::string key(serialized->data(), serialized->size());
        if (seen.insert(std::move(key)).second) {
            distinct_literals.push_back(literal);
        }
    }
    if (!bitmap_reader_) {
        return EmptyResult();
    }
    return IntersectKeys(distinct_literals);
}

Result<std::optional<Literal>> MultiValueBitmapIndexReader::EncodeChildQueryKey(
    int32_t field_id, const std::shared_ptr<arrow::DataType>& child_type,
    const KeySerializer& child_serializer, const Literal& literal) const {
    Literal key_literal = literal;
    if (child_type->id() == arrow::Type::DECIMAL128) {
        if (literal.GetType() != FieldType::DECIMAL) {
            return std::optional<Literal>();
        }
        const auto& decimal_type = checked_cast<const arrow::Decimal128Type&>(*child_type);
        const Decimal input_decimal = literal.GetValue<Decimal>();
        arrow::Decimal128 input_value(input_decimal.HighBits(), input_decimal.LowBits());
        auto rescaled = input_value.Rescale(input_decimal.Scale(), decimal_type.scale());
        if (!rescaled.ok() || !rescaled.ValueUnsafe().FitsInPrecision(decimal_type.precision())) {
            return std::optional<Literal>();
        }
        auto round_trip =
            rescaled.ValueUnsafe().Rescale(decimal_type.scale(), input_decimal.Scale());
        if (!round_trip.ok() || round_trip.ValueUnsafe() != input_value) {
            return std::optional<Literal>();
        }
        Decimal::int128_t unscaled =
            (static_cast<Decimal::int128_t>(rescaled.ValueUnsafe().high_bits()) << 64) |
            static_cast<Decimal::uint128_t>(rescaled.ValueUnsafe().low_bits());
        key_literal = Literal(Decimal(decimal_type.precision(), decimal_type.scale(), unscaled));
    }

    // Only return exact matches: encoding must not truncate the query's precision.
    Result<std::shared_ptr<Bytes>> child_bytes_result = child_serializer.Serialize(key_literal);
    if (!child_bytes_result.ok()) {
        return std::optional<Literal>();
    }
    const std::shared_ptr<Bytes>& child_bytes = child_bytes_result.value();
    PAIMON_ASSIGN_OR_RAISE(Literal decoded,
                           child_serializer.Deserialize(MemorySlice::Wrap(child_bytes)));
    PAIMON_ASSIGN_OR_RAISE(int32_t cmp, key_literal.CompareTo(decoded));
    if (cmp != 0) {
        return std::optional<Literal>();
    }

    std::shared_ptr<Bytes> encoded =
        Bytes::AllocateBytes(sizeof(int32_t) + child_bytes->size(), pool_.get());
    WriteBigEndianInt32(encoded->data(), field_id);
    if (child_bytes->size() > 0) {
        std::memcpy(encoded->data() + sizeof(int32_t), child_bytes->data(), child_bytes->size());
    }
    return std::optional<Literal>(Literal(FieldType::BINARY, encoded->data(), encoded->size()));
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::VisitArrayField(
    int32_t field_id, Function::Type function_type, const std::vector<Literal>& literals) {
    if (!is_row_array_ || indexed_children_.count(field_id) == 0 ||
        !SupportsArrayField(function_type, literals)) {
        return UnsupportedResult();
    }
    auto child_iter = child_types_.find(field_id);
    if (child_iter == child_types_.end()) {
        return UnsupportedResult();
    }
    const std::shared_ptr<arrow::DataType>& child_type = child_iter->second;
    Result<std::shared_ptr<KeySerializer>> child_serializer_result =
        CreateChildSerializer(child_type, pool_);
    if (!child_serializer_result.ok()) {
        return UnsupportedResult();
    }
    const std::shared_ptr<KeySerializer>& child_serializer = child_serializer_result.value();

    const bool match_all = function_type == Function::Type::ARRAY_CONTAINS_ALL;
    std::unordered_set<std::string> seen;
    std::vector<Literal> encoded_keys;
    encoded_keys.reserve(literals.size());
    for (const Literal& literal : literals) {
        if (literal.IsNull()) {
            if (match_all || function_type == Function::Type::ARRAY_CONTAINS) {
                return EmptyResult();
            }
            continue;
        }
        PAIMON_ASSIGN_OR_RAISE(
            std::optional<Literal> encoded,
            EncodeChildQueryKey(field_id, child_type, *child_serializer, literal));
        if (!encoded.has_value()) {
            return UnsupportedResult();
        }
        std::string key = encoded->GetValue<std::string>();
        if (seen.insert(std::move(key)).second) {
            encoded_keys.push_back(std::move(encoded.value()));
        }
    }

    if (encoded_keys.empty()) {
        return EmptyResult();
    }
    if (!bitmap_reader_) {
        return EmptyResult();
    }
    if (match_all) {
        return IntersectKeys(encoded_keys);
    }
    if (encoded_keys.size() == 1) {
        return bitmap_reader_->VisitEqual(encoded_keys[0]);
    }
    return bitmap_reader_->VisitIn(encoded_keys);
}

Result<std::shared_ptr<GlobalIndexResult>> MultiValueBitmapIndexReader::IntersectKeys(
    const std::vector<Literal>& keys) {
    std::shared_ptr<GlobalIndexResult> result;
    for (const Literal& key : keys) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<GlobalIndexResult> current,
                               bitmap_reader_->VisitEqual(key));
        if (!current) {
            return UnsupportedResult();
        }
        if (!result) {
            result = std::move(current);
        } else {
            PAIMON_ASSIGN_OR_RAISE(result, result->And(current));
        }
        PAIMON_ASSIGN_OR_RAISE(bool is_empty, result->IsEmpty());
        if (is_empty) {
            break;
        }
    }
    return result ? result : EmptyResult();
}

Result<std::shared_ptr<ScoredGlobalIndexResult>> MultiValueBitmapIndexReader::VisitVectorSearch(
    const std::shared_ptr<VectorSearch>& /*vector_search*/) {
    return Status::Invalid("MultiValueBitmapIndexReader does not support vector search.");
}

Result<std::shared_ptr<ScoredGlobalIndexResult>> MultiValueBitmapIndexReader::VisitFullTextSearch(
    const std::shared_ptr<FullTextSearch>& /*full_text_search*/) {
    return Status::Invalid("MultiValueBitmapIndexReader does not support full text search.");
}

}  // namespace paimon
