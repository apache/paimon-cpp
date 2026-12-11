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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "paimon/format/nimble/nimble_decoder.h"

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <type_traits>
#include <utility>

#include "paimon/format/nimble/nimble_bytes.h"
#include "paimon/format/nimble/nimble_compression.h"

namespace paimon::nimble {

namespace {

/// Nesting deeper than this is treated as corrupt data rather than recursed into.
constexpr int32_t kMaxDepth = 32;

/// ALP's largest exponent and factor, backed by kPow10.
constexpr uint32_t kAlpMaxExponent = 23;
constexpr std::array<double, 24> kPow10 = {1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,  1e7,
                                           1e8,  1e9,  1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
                                           1e16, 1e17, 1e18, 1e19, 1e20, 1e21, 1e22, 1e23};

template <typename T>
struct NumericTraits {
    using Value = T;
    static constexpr bool kIsBool = false;
    static constexpr bool kIsString = false;

    static bool Accepts(DataType type) {
        return type != DataType::kBool && type != DataType::kString &&
               DataTypeWidth(type) == sizeof(T);
    }

    static Result<T> ReadValue(ByteReader* reader) {
        return reader->Read<T>();
    }
};

struct BoolTraits {
    using Value = uint8_t;
    static constexpr bool kIsBool = true;
    static constexpr bool kIsString = false;

    static bool Accepts(DataType type) {
        return type == DataType::kBool;
    }

    static Result<uint8_t> ReadValue(ByteReader* reader) {
        PAIMON_ASSIGN_OR_RAISE(uint8_t value, reader->Read<uint8_t>());
        return static_cast<uint8_t>(value != 0 ? 1 : 0);
    }
};

struct StringTraits {
    using Value = std::string_view;
    static constexpr bool kIsBool = false;
    static constexpr bool kIsString = true;

    static bool Accepts(DataType type) {
        return type == DataType::kString;
    }

    static Result<std::string_view> ReadValue(ByteReader* reader) {
        return reader->ReadLengthPrefixed();
    }
};

Status Corrupt(std::string_view what) {
    return Status::Invalid("corrupt Nimble encoding: ", what);
}

Status CheckEnd(const ByteReader& reader, std::string_view encoding) {
    if (reader.Remaining() != 0) {
        return Status::Invalid("corrupt Nimble encoding: ", reader.Remaining(),
                               " unexpected trailing bytes in ", encoding, " encoding");
    }
    return Status::OK();
}

/// Reads `bit_width` bits starting at `bit_pos` from a little-endian bit-packed buffer, treating
/// bytes past its end as zeros.
uint64_t ReadBits(std::string_view packed, uint64_t bit_pos, uint32_t bit_width) {
    if (bit_width == 0) {
        return 0;
    }
    const uint64_t byte = bit_pos >> 3;
    const auto shift = static_cast<uint32_t>(bit_pos & 7);
    uint64_t word = 0;
    if (byte < packed.size()) {
        const size_t available = std::min<size_t>(sizeof(word), packed.size() - byte);
        std::memcpy(&word, packed.data() + byte, available);
    }
    uint64_t value = word >> shift;
    if (shift + bit_width > 64 && byte + 8 < packed.size()) {
        const auto next = static_cast<uint8_t>(packed[byte + 8]);
        value |= static_cast<uint64_t>(next) << (64 - shift);
    }
    const uint64_t mask = bit_width >= 64 ? ~0ULL : ((1ULL << bit_width) - 1);
    return value & mask;
}

/// The value at bit `bit_pos` of a bit-packed buffer of `size` bytes, `bit_width` bits wide and
/// masked by `mask`: one unaligned 64-bit load when the value lies within the 8 bytes from its
/// first byte, which holds for widths up to 57 bits and, thanks to the 7 bytes of slop the writer
/// pads packed payloads with, for every value but the last few. Otherwise ReadBits().
inline uint64_t ReadPacked(const uint8_t* data, size_t size, uint64_t bit_pos, uint32_t bit_width,
                           uint64_t mask) {
    const uint64_t byte = bit_pos >> 3;
    if (bit_width <= 57 && byte + sizeof(uint64_t) <= size) {
        uint64_t word;
        std::memcpy(&word, data + byte, sizeof(word));
        return (word >> (bit_pos & 7)) & mask;
    }
    return ReadBits(std::string_view(reinterpret_cast<const char*>(data), size), bit_pos,
                    bit_width);
}

/// Writes the `count` values of a bit-packed buffer from value `first` on to `out`, each the
/// packed `bit_width` bits plus `baseline`.
template <typename T>
void UnpackFixedBitWidth(std::string_view packed, uint32_t bit_width, T baseline, uint64_t first,
                         uint64_t count, T* out) {
    const auto base = static_cast<uint64_t>(baseline);
    if (bit_width == 0) {
        for (uint64_t i = 0; i < count; ++i) {
            out[i] = baseline;
        }
        return;
    }
    const auto* data = reinterpret_cast<const uint8_t*>(packed.data());
    const size_t size = packed.size();
    const uint64_t mask = bit_width >= 64 ? ~0ULL : ((1ULL << bit_width) - 1);
    uint64_t bit_pos = first * bit_width;
    uint64_t i = 0;
    if (bit_width <= 57) {
        // The loop of ReadPacked() inlined: the bound check moves out of the per-value work.
        const uint64_t safe_bits =
            size >= sizeof(uint64_t) ? (static_cast<uint64_t>(size) - sizeof(uint64_t)) * 8 : 0;
        for (; i < count && bit_pos <= safe_bits; ++i, bit_pos += bit_width) {
            uint64_t word;
            std::memcpy(&word, data + (bit_pos >> 3), sizeof(word));
            out[i] = static_cast<T>(((word >> (bit_pos & 7)) & mask) + base);
        }
    }
    for (; i < count; ++i, bit_pos += bit_width) {
        out[i] = static_cast<T>(ReadBits(packed, bit_pos, bit_width) + base);
    }
}

class DecoderImpl {
 public:
    explicit DecoderImpl(const Decoder& decoder) : decoder_(decoder) {}

    template <typename Traits>
    Status Decode(std::string_view data, uint32_t max_rows, int32_t depth,
                  std::vector<typename Traits::Value>* values,
                  std::vector<uint8_t>* non_nulls) const {
        using Value = typename Traits::Value;
        if (depth > kMaxDepth) {
            return Corrupt("encodings are nested too deeply");
        }
        PAIMON_ASSIGN_OR_RAISE(EncodingPrefix prefix, decoder_.ReadPrefix(data));
        if (prefix.row_count > max_rows) {
            return Status::Invalid("corrupt Nimble encoding: ", prefix.row_count,
                                   " rows exceed the expected maximum of ", max_rows);
        }
        if (!Traits::Accepts(prefix.data_type)) {
            return Status::Invalid("corrupt Nimble encoding: data type ",
                                   static_cast<int32_t>(prefix.data_type),
                                   " does not match the stream type");
        }
        const uint32_t rows = prefix.row_count;
        const size_t base = values->size();
        values->reserve(base + rows);
        ByteReader reader(prefix.body);
        switch (prefix.encoding) {
            case EncodingType::kTrivial:
                PAIMON_RETURN_NOT_OK(DecodeTrivial<Traits>(prefix, depth, &reader, values));
                break;
            case EncodingType::kConstant: {
                PAIMON_ASSIGN_OR_RAISE(Value value, Traits::ReadValue(&reader));
                PAIMON_RETURN_NOT_OK(CheckEnd(reader, "constant"));
                values->insert(values->end(), rows, value);
                break;
            }
            case EncodingType::kRle:
                PAIMON_RETURN_NOT_OK(DecodeRle<Traits>(rows, depth, &reader, values));
                break;
            case EncodingType::kDictionary:
                PAIMON_RETURN_NOT_OK(DecodeDictionary<Traits>(rows, depth, &reader, values));
                break;
            case EncodingType::kFixedBitWidth:
                PAIMON_RETURN_NOT_OK(DecodeFixedBitWidth<Traits>(rows, &reader, values));
                break;
            case EncodingType::kVarint:
                PAIMON_RETURN_NOT_OK(DecodeVarint<Traits>(rows, &reader, values));
                break;
            case EncodingType::kDelta:
                PAIMON_RETURN_NOT_OK(DecodeDelta<Traits>(rows, depth, &reader, values));
                break;
            case EncodingType::kMainlyConstant:
                PAIMON_RETURN_NOT_OK(DecodeMainlyConstant<Traits>(rows, depth, &reader, values));
                break;
            case EncodingType::kSparseBool:
                PAIMON_RETURN_NOT_OK(DecodeSparseBool<Traits>(rows, depth, &reader, values));
                break;
            case EncodingType::kPrefix:
                PAIMON_RETURN_NOT_OK(DecodePrefixStrings<Traits>(rows, &reader, values));
                break;
            case EncodingType::kAlp:
                PAIMON_RETURN_NOT_OK(DecodeAlp<Traits>(prefix, depth, &reader, values));
                break;
            case EncodingType::kNullable:
                return DecodeNullable<Traits>(rows, depth, &reader, values, non_nulls);
            case EncodingType::kSentinel:
                return DecodeSentinel<Traits>(rows, depth, &reader, values, non_nulls);
            default:
                return Status::NotImplemented(
                    "Nimble encoding type ", static_cast<int32_t>(prefix.encoding), " (",
                    EncodingTypeName(static_cast<uint8_t>(prefix.encoding)), ") is not supported");
        }
        if (values->size() != base + rows) {
            return Status::Invalid("corrupt Nimble encoding: decoded ", values->size() - base,
                                   " values, expected ", rows);
        }
        if (non_nulls != nullptr) {
            non_nulls->insert(non_nulls->end(), rows, 1);
        }
        return Status::OK();
    }

    template <typename T>
    Status DecodeIntegers(std::string_view data, uint32_t max_rows, int32_t depth,
                          std::vector<T>* values) const {
        PAIMON_ASSIGN_OR_RAISE(EncodingPrefix prefix, decoder_.ReadPrefix(data));
        if (!IsIntegerDataType(prefix.data_type)) {
            return Status::Invalid(
                "corrupt Nimble encoding: expected an integer array, got data "
                "type ",
                static_cast<int32_t>(prefix.data_type));
        }
        const uint32_t width = DataTypeWidth(prefix.data_type);
        if (width == sizeof(T)) {
            return Decode<NumericTraits<T>>(data, max_rows, depth, values, nullptr);
        }
        switch (width) {
            case 1:
                return DecodeAndConvert<uint8_t, T>(data, max_rows, depth, values);
            case 2:
                return DecodeAndConvert<uint16_t, T>(data, max_rows, depth, values);
            case 4:
                return DecodeAndConvert<uint32_t, T>(data, max_rows, depth, values);
            case 8:
                return DecodeAndConvert<uint64_t, T>(data, max_rows, depth, values);
            default:
                return Corrupt("invalid integer width");
        }
    }

    /// Decode() restricted to the rows of `selection`: appends `selection.count` values and, when
    /// `non_nulls` is not null, as many validity flags. `decoded_rows`, when not null, receives
    /// the row count of the array.
    template <typename Traits>
    Status DecodeSelected(std::string_view data, uint32_t max_rows, int32_t depth,
                          RowSelection selection, std::vector<typename Traits::Value>* values,
                          std::vector<uint8_t>* non_nulls, uint32_t* decoded_rows) const {
        using Value = typename Traits::Value;
        if (depth > kMaxDepth) {
            return Corrupt("encodings are nested too deeply");
        }
        PAIMON_ASSIGN_OR_RAISE(EncodingPrefix prefix, decoder_.ReadPrefix(data));
        if (prefix.row_count > max_rows) {
            return Status::Invalid("corrupt Nimble encoding: ", prefix.row_count,
                                   " rows exceed the expected maximum of ", max_rows);
        }
        if (!Traits::Accepts(prefix.data_type)) {
            return Status::Invalid("corrupt Nimble encoding: data type ",
                                   static_cast<int32_t>(prefix.data_type),
                                   " does not match the stream type");
        }
        const uint32_t rows = prefix.row_count;
        if (decoded_rows != nullptr) {
            *decoded_rows = rows;
        }
        if (selection.count > 0 && selection.rows[selection.count - 1] >= rows) {
            return Corrupt("selected row is out of range");
        }
        const size_t base = values->size();
        values->reserve(base + selection.count);
        ByteReader reader(prefix.body);
        switch (prefix.encoding) {
            case EncodingType::kTrivial:
                PAIMON_RETURN_NOT_OK(
                    SelectTrivial<Traits>(prefix, depth, &reader, selection, values));
                break;
            case EncodingType::kConstant: {
                PAIMON_ASSIGN_OR_RAISE(Value value, Traits::ReadValue(&reader));
                PAIMON_RETURN_NOT_OK(CheckEnd(reader, "constant"));
                values->insert(values->end(), selection.count, value);
                break;
            }
            case EncodingType::kDictionary:
                PAIMON_RETURN_NOT_OK(
                    SelectDictionary<Traits>(rows, depth, &reader, selection, values));
                break;
            case EncodingType::kFixedBitWidth:
                PAIMON_RETURN_NOT_OK(SelectFixedBitWidth<Traits>(rows, &reader, selection, values));
                break;
            case EncodingType::kNullable:
                return SelectNullable<Traits>(rows, depth, &reader, selection, values, non_nulls);
            default:
                return DecodeAndGather<Traits>(data, max_rows, depth, selection, values, non_nulls);
        }
        if (values->size() != base + selection.count) {
            return Status::Invalid("corrupt Nimble encoding: decoded ", values->size() - base,
                                   " values, expected ", selection.count);
        }
        if (non_nulls != nullptr) {
            non_nulls->insert(non_nulls->end(), selection.count, 1);
        }
        return Status::OK();
    }

 private:
    /// DecodeIntegers() restricted to the rows of `selection`.
    template <typename T>
    Status SelectIntegers(std::string_view data, uint32_t max_rows, int32_t depth,
                          RowSelection selection, std::vector<T>* values,
                          uint32_t* decoded_rows) const {
        PAIMON_ASSIGN_OR_RAISE(EncodingPrefix prefix, decoder_.ReadPrefix(data));
        if (!IsIntegerDataType(prefix.data_type)) {
            return Status::Invalid(
                "corrupt Nimble encoding: expected an integer array, got data "
                "type ",
                static_cast<int32_t>(prefix.data_type));
        }
        const uint32_t width = DataTypeWidth(prefix.data_type);
        if (width == sizeof(T)) {
            return DecodeSelected<NumericTraits<T>>(data, max_rows, depth, selection, values,
                                                    nullptr, decoded_rows);
        }
        switch (width) {
            case 1:
                return SelectAndConvert<uint8_t, T>(data, max_rows, depth, selection, values,
                                                    decoded_rows);
            case 2:
                return SelectAndConvert<uint16_t, T>(data, max_rows, depth, selection, values,
                                                     decoded_rows);
            case 4:
                return SelectAndConvert<uint32_t, T>(data, max_rows, depth, selection, values,
                                                     decoded_rows);
            case 8:
                return SelectAndConvert<uint64_t, T>(data, max_rows, depth, selection, values,
                                                     decoded_rows);
            default:
                return Corrupt("invalid integer width");
        }
    }

    template <typename From, typename To>
    Status SelectAndConvert(std::string_view data, uint32_t max_rows, int32_t depth,
                            RowSelection selection, std::vector<To>* values,
                            uint32_t* decoded_rows) const {
        std::vector<From> decoded;
        PAIMON_RETURN_NOT_OK(DecodeSelected<NumericTraits<From>>(data, max_rows, depth, selection,
                                                                 &decoded, nullptr, decoded_rows));
        values->reserve(values->size() + decoded.size());
        for (From value : decoded) {
            if constexpr (sizeof(From) > sizeof(To)) {
                if (value > std::numeric_limits<To>::max()) {
                    return Corrupt("integer value does not fit the expected width");
                }
            }
            values->push_back(static_cast<To>(value));
        }
        return Status::OK();
    }

    /// Decodes every row, then keeps the selected ones: for encodings whose values cannot be
    /// located without decoding the rows before them.
    template <typename Traits>
    Status DecodeAndGather(std::string_view data, uint32_t max_rows, int32_t depth,
                           RowSelection selection, std::vector<typename Traits::Value>* values,
                           std::vector<uint8_t>* non_nulls) const {
        std::vector<typename Traits::Value> all;
        std::vector<uint8_t> all_non_nulls;
        PAIMON_RETURN_NOT_OK(Decode<Traits>(data, max_rows, depth, &all,
                                            non_nulls == nullptr ? nullptr : &all_non_nulls));
        // Decode() appended one value per row, and the selection is below the row count.
        for (size_t i = 0; i < selection.count; ++i) {
            values->push_back(all[selection.rows[i]]);
            if (non_nulls != nullptr) {
                non_nulls->push_back(all_non_nulls[selection.rows[i]]);
            }
        }
        return Status::OK();
    }

    template <typename Traits>
    Status SelectTrivial(const EncodingPrefix& prefix, int32_t depth, ByteReader* reader,
                         RowSelection selection,
                         std::vector<typename Traits::Value>* values) const {
        const uint32_t rows = prefix.row_count;
        PAIMON_ASSIGN_OR_RAISE(uint8_t compression_byte, reader->Read<uint8_t>());
        const auto compression = static_cast<CompressionType>(compression_byte);
        if constexpr (Traits::kIsString) {
            PAIMON_ASSIGN_OR_RAISE(std::string_view lengths_data, reader->ReadLengthPrefixed());
            std::vector<uint32_t> lengths;
            PAIMON_RETURN_NOT_OK(DecodeIntegers<uint32_t>(lengths_data, rows, depth + 1, &lengths));
            if (lengths.size() != rows) {
                return Corrupt("string length count does not match the row count");
            }
            PAIMON_ASSIGN_OR_RAISE(std::string_view blob,
                                   MaybeDecompress(compression, reader->Rest()));
            // The offset of a selected value sums the lengths before it, up to the last selected
            // row only.
            const uint32_t* raw_lengths = lengths.data();
            uint64_t pos = 0;
            uint32_t row = 0;
            for (size_t i = 0; i < selection.count; ++i) {
                const uint32_t target = selection.rows[i];
                for (; row < target; ++row) {
                    pos += raw_lengths[row];
                }
                const uint32_t length = raw_lengths[target];
                if (pos > blob.size() || length > blob.size() - pos) {
                    return Corrupt("string lengths exceed the string data");
                }
                values->push_back(blob.substr(pos, length));
            }
            return Status::OK();
        } else if constexpr (Traits::kIsBool) {
            PAIMON_ASSIGN_OR_RAISE(std::string_view bitmap,
                                   MaybeDecompress(compression, reader->Rest()));
            if (bitmap.size() < (static_cast<uint64_t>(rows) + 7) / 8) {
                return Corrupt("bool bitmap is shorter than the row count");
            }
            for (size_t i = 0; i < selection.count; ++i) {
                const uint32_t row = selection.rows[i];
                const auto byte = static_cast<uint8_t>(bitmap[row >> 3]);
                values->push_back(static_cast<uint8_t>((byte >> (row & 7)) & 1));
            }
            return Status::OK();
        } else {
            using T = typename Traits::Value;
            std::string decompressed;
            std::string_view bytes = reader->Rest();
            if (compression != CompressionType::kUncompressed) {
                PAIMON_ASSIGN_OR_RAISE(decompressed, Decompress(compression, bytes));
                bytes = decompressed;
            }
            if (bytes.size() != static_cast<uint64_t>(rows) * sizeof(T)) {
                return Corrupt("trivial data size does not match the row count");
            }
            const size_t base = values->size();
            values->resize(base + selection.count);
            T* out = values->data() + base;
            for (size_t i = 0; i < selection.count; ++i) {
                std::memcpy(out + i,
                            bytes.data() + static_cast<size_t>(selection.rows[i]) * sizeof(T),
                            sizeof(T));
            }
            return Status::OK();
        }
    }

    template <typename Traits>
    Status SelectDictionary(uint32_t rows, int32_t depth, ByteReader* reader,
                            RowSelection selection,
                            std::vector<typename Traits::Value>* values) const {
        using Value = typename Traits::Value;
        if constexpr (Traits::kIsBool) {
            return Corrupt("dictionary encoding cannot hold bools");
        } else {
            PAIMON_ASSIGN_OR_RAISE(std::string_view alphabet_data, reader->ReadLengthPrefixed());
            std::vector<Value> alphabet;
            PAIMON_RETURN_NOT_OK(
                Decode<Traits>(alphabet_data, rows, depth + 1, &alphabet, nullptr));
            std::vector<uint32_t> indices;
            uint32_t index_rows = 0;
            PAIMON_RETURN_NOT_OK(SelectIntegers<uint32_t>(reader->Rest(), rows, depth + 1,
                                                          selection, &indices, &index_rows));
            if (index_rows != rows || indices.size() != selection.count) {
                return Corrupt("dictionary index count does not match the row count");
            }
            for (uint32_t index : indices) {
                if (index >= alphabet.size()) {
                    return Corrupt("dictionary index is out of range");
                }
                values->push_back(alphabet[index]);
            }
            return Status::OK();
        }
    }

    template <typename Traits>
    Status SelectFixedBitWidth(uint32_t rows, ByteReader* reader, RowSelection selection,
                               std::vector<typename Traits::Value>* values) const {
        if constexpr (Traits::kIsBool || Traits::kIsString) {
            return Corrupt("fixed bit width encoding requires a numeric type");
        } else {
            using T = typename Traits::Value;
            PAIMON_ASSIGN_OR_RAISE(uint8_t compression_byte, reader->Read<uint8_t>());
            PAIMON_ASSIGN_OR_RAISE(T baseline, reader->Read<T>());
            PAIMON_ASSIGN_OR_RAISE(uint8_t bit_width, reader->Read<uint8_t>());
            if (bit_width > 64) {
                return Corrupt("fixed bit width exceeds 64 bits");
            }
            std::string decompressed;
            std::string_view packed = reader->Rest();
            const auto compression = static_cast<CompressionType>(compression_byte);
            if (compression != CompressionType::kUncompressed) {
                PAIMON_ASSIGN_OR_RAISE(decompressed, Decompress(compression, packed));
                packed = decompressed;
            }
            const uint64_t total_bits = static_cast<uint64_t>(rows) * bit_width;
            if (packed.size() < (total_bits + 7) / 8) {
                return Corrupt("fixed bit width payload is shorter than the row count");
            }
            const size_t base = values->size();
            values->resize(base + selection.count);
            T* out = values->data() + base;
            if (selection.count > 0 &&
                selection.rows[selection.count - 1] - selection.rows[0] + 1 == selection.count) {
                // Ascending distinct rows spanning as many rows as they number are contiguous.
                UnpackFixedBitWidth<T>(packed, bit_width, baseline, selection.rows[0],
                                       selection.count, out);
                return Status::OK();
            }
            const auto* data = reinterpret_cast<const uint8_t*>(packed.data());
            const uint64_t mask = bit_width >= 64 ? ~0ULL : ((1ULL << bit_width) - 1);
            for (size_t i = 0; i < selection.count; ++i) {
                const uint64_t packed_value = ReadPacked(
                    data, packed.size(), static_cast<uint64_t>(selection.rows[i]) * bit_width,
                    bit_width, mask);
                out[i] = static_cast<T>(packed_value + static_cast<uint64_t>(baseline));
            }
            return Status::OK();
        }
    }

    template <typename Traits>
    Status SelectNullable(uint32_t rows, int32_t depth, ByteReader* reader, RowSelection selection,
                          std::vector<typename Traits::Value>* values,
                          std::vector<uint8_t>* non_nulls) const {
        using Value = typename Traits::Value;
        if (non_nulls == nullptr) {
            return Corrupt("unexpected nullable encoding in a non-nullable array");
        }
        PAIMON_ASSIGN_OR_RAISE(std::string_view values_data, reader->ReadLengthPrefixed());
        std::vector<uint8_t> present;
        PAIMON_RETURN_NOT_OK(
            Decode<BoolTraits>(reader->Rest(), rows, depth + 1, &present, nullptr));
        if (present.size() != rows) {
            return Corrupt("nullable flag count does not match the row count");
        }
        // The index among the non-null values of each selected non-null row, and the count of
        // non-null values the nested array has to hold.
        const uint8_t* flags = present.data();
        std::vector<uint32_t> dense_rows;
        dense_rows.reserve(selection.count);
        uint32_t non_null_count = 0;
        size_t next = 0;
        for (uint32_t row = 0; row < rows; ++row) {
            if (next < selection.count && selection.rows[next] == row) {
                if (flags[row] != 0) {
                    dense_rows.push_back(non_null_count);
                }
                ++next;
            }
            non_null_count += flags[row];
        }
        std::vector<Value> dense;
        uint32_t dense_rows_total = 0;
        PAIMON_RETURN_NOT_OK(DecodeSelected<Traits>(
            values_data, rows, depth + 1, RowSelection{dense_rows.data(), dense_rows.size()},
            &dense, nullptr, &dense_rows_total));
        if (dense_rows_total != non_null_count) {
            return Corrupt("nullable value count does not match the non-null rows");
        }
        size_t next_dense = 0;
        for (size_t i = 0; i < selection.count; ++i) {
            const uint8_t flag = flags[selection.rows[i]];
            values->push_back(flag != 0 ? dense[next_dense++] : Value{});
            non_nulls->push_back(flag);
        }
        return Status::OK();
    }

    template <typename From, typename To>
    Status DecodeAndConvert(std::string_view data, uint32_t max_rows, int32_t depth,
                            std::vector<To>* values) const {
        std::vector<From> decoded;
        PAIMON_RETURN_NOT_OK(Decode<NumericTraits<From>>(data, max_rows, depth, &decoded, nullptr));
        values->reserve(values->size() + decoded.size());
        for (From value : decoded) {
            if constexpr (sizeof(From) > sizeof(To)) {
                if (value > std::numeric_limits<To>::max()) {
                    return Corrupt("integer value does not fit the expected width");
                }
            }
            values->push_back(static_cast<To>(value));
        }
        return Status::OK();
    }

    Result<std::string_view> MaybeDecompress(CompressionType compression,
                                             std::string_view payload) const {
        if (compression == CompressionType::kUncompressed) {
            return payload;
        }
        PAIMON_ASSIGN_OR_RAISE(std::string decompressed, Decompress(compression, payload));
        return decoder_.arena()->Add(std::move(decompressed));
    }

    template <typename Traits>
    Status DecodeTrivial(const EncodingPrefix& prefix, int32_t depth, ByteReader* reader,
                         std::vector<typename Traits::Value>* values) const {
        const uint32_t rows = prefix.row_count;
        PAIMON_ASSIGN_OR_RAISE(uint8_t compression_byte, reader->Read<uint8_t>());
        const auto compression = static_cast<CompressionType>(compression_byte);
        if constexpr (Traits::kIsString) {
            PAIMON_ASSIGN_OR_RAISE(std::string_view lengths_data, reader->ReadLengthPrefixed());
            std::vector<uint32_t> lengths;
            PAIMON_RETURN_NOT_OK(DecodeIntegers<uint32_t>(lengths_data, rows, depth + 1, &lengths));
            if (lengths.size() != rows) {
                return Corrupt("string length count does not match the row count");
            }
            PAIMON_ASSIGN_OR_RAISE(std::string_view blob,
                                   MaybeDecompress(compression, reader->Rest()));
            const size_t base = values->size();
            values->resize(base + rows);
            std::string_view* out = values->data() + base;
            const uint32_t* raw_lengths = lengths.data();
            const char* blob_data = blob.data();
            const uint64_t blob_size = blob.size();
            uint64_t pos = 0;
            for (uint32_t i = 0; i < rows; ++i) {
                const uint32_t length = raw_lengths[i];
                if (length > blob_size - pos) {
                    return Corrupt("string lengths exceed the string data");
                }
                out[i] = std::string_view(blob_data + pos, length);
                pos += length;
            }
            return Status::OK();
        } else if constexpr (Traits::kIsBool) {
            PAIMON_ASSIGN_OR_RAISE(std::string_view bitmap,
                                   MaybeDecompress(compression, reader->Rest()));
            if (bitmap.size() < (static_cast<uint64_t>(rows) + 7) / 8) {
                return Corrupt("bool bitmap is shorter than the row count");
            }
            const size_t base = values->size();
            values->resize(base + rows);
            UnpackBools(reinterpret_cast<const uint8_t*>(bitmap.data()), /*bit_offset=*/0, rows,
                        values->data() + base);
            return Status::OK();
        } else {
            using T = typename Traits::Value;
            std::string decompressed;
            std::string_view bytes = reader->Rest();
            if (compression != CompressionType::kUncompressed) {
                PAIMON_ASSIGN_OR_RAISE(decompressed, Decompress(compression, bytes));
                bytes = decompressed;
            }
            if (bytes.size() != static_cast<uint64_t>(rows) * sizeof(T)) {
                return Corrupt("trivial data size does not match the row count");
            }
            const size_t base = values->size();
            values->resize(base + rows);
            if (rows > 0) {
                std::memcpy(values->data() + base, bytes.data(), bytes.size());
            }
            return Status::OK();
        }
    }

    template <typename Traits>
    Status DecodeRle(uint32_t rows, int32_t depth, ByteReader* reader,
                     std::vector<typename Traits::Value>* values) const {
        using Value = typename Traits::Value;
        PAIMON_ASSIGN_OR_RAISE(std::string_view runs_data, reader->ReadLengthPrefixed());
        std::vector<uint32_t> runs;
        PAIMON_RETURN_NOT_OK(DecodeIntegers<uint32_t>(runs_data, rows, depth + 1, &runs));
        std::vector<Value> run_values;
        if constexpr (Traits::kIsBool) {
            PAIMON_ASSIGN_OR_RAISE(uint8_t initial, Traits::ReadValue(reader));
            PAIMON_RETURN_NOT_OK(CheckEnd(*reader, "RLE"));
            uint8_t value = initial;
            run_values.reserve(runs.size());
            for (size_t i = 0; i < runs.size(); ++i) {
                run_values.push_back(value);
                value = static_cast<uint8_t>(value ^ 1);
            }
        } else {
            PAIMON_RETURN_NOT_OK(Decode<Traits>(reader->Rest(), static_cast<uint32_t>(runs.size()),
                                                depth + 1, &run_values, nullptr));
            if (run_values.size() != runs.size()) {
                return Corrupt("RLE run value count does not match the run count");
            }
        }
        uint64_t total = 0;
        for (size_t i = 0; i < runs.size(); ++i) {
            total += runs[i];
            if (total > rows) {
                return Corrupt("RLE runs exceed the row count");
            }
            values->insert(values->end(), runs[i], run_values[i]);
        }
        return Status::OK();
    }

    template <typename Traits>
    Status DecodeDictionary(uint32_t rows, int32_t depth, ByteReader* reader,
                            std::vector<typename Traits::Value>* values) const {
        using Value = typename Traits::Value;
        if constexpr (Traits::kIsBool) {
            return Corrupt("dictionary encoding cannot hold bools");
        } else {
            PAIMON_ASSIGN_OR_RAISE(std::string_view alphabet_data, reader->ReadLengthPrefixed());
            std::vector<Value> alphabet;
            PAIMON_RETURN_NOT_OK(
                Decode<Traits>(alphabet_data, rows, depth + 1, &alphabet, nullptr));
            std::vector<uint32_t> indices;
            PAIMON_RETURN_NOT_OK(
                DecodeIntegers<uint32_t>(reader->Rest(), rows, depth + 1, &indices));
            if (indices.size() != rows) {
                return Corrupt("dictionary index count does not match the row count");
            }
            const size_t base = values->size();
            values->resize(base + rows);
            Value* out = values->data() + base;
            const uint32_t* raw_indices = indices.data();
            const Value* entries = alphabet.data();
            const size_t entry_count = alphabet.size();
            for (uint32_t i = 0; i < rows; ++i) {
                const uint32_t index = raw_indices[i];
                if (index >= entry_count) {
                    return Corrupt("dictionary index is out of range");
                }
                out[i] = entries[index];
            }
            return Status::OK();
        }
    }

    template <typename Traits>
    Status DecodeFixedBitWidth(uint32_t rows, ByteReader* reader,
                               std::vector<typename Traits::Value>* values) const {
        if constexpr (Traits::kIsBool || Traits::kIsString) {
            return Corrupt("fixed bit width encoding requires a numeric type");
        } else {
            using T = typename Traits::Value;
            PAIMON_ASSIGN_OR_RAISE(uint8_t compression_byte, reader->Read<uint8_t>());
            PAIMON_ASSIGN_OR_RAISE(T baseline, reader->Read<T>());
            PAIMON_ASSIGN_OR_RAISE(uint8_t bit_width, reader->Read<uint8_t>());
            if (bit_width > 64) {
                return Corrupt("fixed bit width exceeds 64 bits");
            }
            std::string decompressed;
            std::string_view packed = reader->Rest();
            const auto compression = static_cast<CompressionType>(compression_byte);
            if (compression != CompressionType::kUncompressed) {
                PAIMON_ASSIGN_OR_RAISE(decompressed, Decompress(compression, packed));
                packed = decompressed;
            }
            const uint64_t total_bits = static_cast<uint64_t>(rows) * bit_width;
            if (packed.size() < (total_bits + 7) / 8) {
                return Corrupt("fixed bit width payload is shorter than the row count");
            }
            const size_t base = values->size();
            values->resize(base + rows);
            UnpackFixedBitWidth<T>(packed, bit_width, baseline, /*first=*/0, rows,
                                   values->data() + base);
            return Status::OK();
        }
    }

    template <typename Traits>
    Status DecodeVarint(uint32_t rows, ByteReader* reader,
                        std::vector<typename Traits::Value>* values) const {
        if constexpr (Traits::kIsBool || Traits::kIsString) {
            return Corrupt("varint encoding requires a numeric type");
        } else {
            using T = typename Traits::Value;
            if constexpr (sizeof(T) != 4 && sizeof(T) != 8) {
                return Corrupt("varint encoding requires a 4 or 8 byte type");
            } else {
                PAIMON_ASSIGN_OR_RAISE(T baseline, reader->Read<T>());
                for (uint32_t i = 0; i < rows; ++i) {
                    uint64_t value = 0;
                    if constexpr (sizeof(T) == 4) {
                        PAIMON_ASSIGN_OR_RAISE(value, reader->ReadVarint32());
                    } else {
                        PAIMON_ASSIGN_OR_RAISE(value, reader->ReadVarint64());
                    }
                    values->push_back(static_cast<T>(value + static_cast<uint64_t>(baseline)));
                }
                return Status::OK();
            }
        }
    }

    template <typename Traits>
    Status DecodeDelta(uint32_t rows, int32_t depth, ByteReader* reader,
                       std::vector<typename Traits::Value>* values) const {
        if constexpr (Traits::kIsBool || Traits::kIsString) {
            return Corrupt("delta encoding requires a numeric type");
        } else {
            using T = typename Traits::Value;
            PAIMON_ASSIGN_OR_RAISE(uint32_t deltas_size, reader->Read<uint32_t>());
            PAIMON_ASSIGN_OR_RAISE(uint32_t restatements_size, reader->Read<uint32_t>());
            PAIMON_ASSIGN_OR_RAISE(std::string_view deltas_data, reader->ReadBytes(deltas_size));
            PAIMON_ASSIGN_OR_RAISE(std::string_view restatements_data,
                                   reader->ReadBytes(restatements_size));
            std::vector<T> deltas;
            std::vector<T> restatements;
            std::vector<uint8_t> is_restatement;
            PAIMON_RETURN_NOT_OK(Decode<Traits>(deltas_data, rows, depth + 1, &deltas, nullptr));
            PAIMON_RETURN_NOT_OK(
                Decode<Traits>(restatements_data, rows, depth + 1, &restatements, nullptr));
            PAIMON_RETURN_NOT_OK(
                Decode<BoolTraits>(reader->Rest(), rows, depth + 1, &is_restatement, nullptr));
            if (is_restatement.size() != rows) {
                return Corrupt("delta restatement flag count does not match the row count");
            }
            size_t next_delta = 0;
            size_t next_restatement = 0;
            T current = 0;
            for (uint32_t i = 0; i < rows; ++i) {
                if (is_restatement[i]) {
                    if (next_restatement >= restatements.size()) {
                        return Corrupt("delta encoding is missing restatements");
                    }
                    current = restatements[next_restatement++];
                } else {
                    if (next_delta >= deltas.size()) {
                        return Corrupt("delta encoding is missing deltas");
                    }
                    current = static_cast<T>(current + deltas[next_delta++]);
                }
                values->push_back(current);
            }
            return Status::OK();
        }
    }

    template <typename Traits>
    Status DecodeMainlyConstant(uint32_t rows, int32_t depth, ByteReader* reader,
                                std::vector<typename Traits::Value>* values) const {
        using Value = typename Traits::Value;
        if constexpr (Traits::kIsBool) {
            return Corrupt("mainly constant encoding cannot hold bools");
        } else {
            PAIMON_ASSIGN_OR_RAISE(std::string_view is_common_data, reader->ReadLengthPrefixed());
            PAIMON_ASSIGN_OR_RAISE(std::string_view other_data, reader->ReadLengthPrefixed());
            PAIMON_ASSIGN_OR_RAISE(Value common, Traits::ReadValue(reader));
            PAIMON_RETURN_NOT_OK(CheckEnd(*reader, "mainly constant"));
            std::vector<uint8_t> is_common;
            PAIMON_RETURN_NOT_OK(
                Decode<BoolTraits>(is_common_data, rows, depth + 1, &is_common, nullptr));
            if (is_common.size() != rows) {
                return Corrupt("mainly constant flag count does not match the row count");
            }
            std::vector<Value> others;
            PAIMON_RETURN_NOT_OK(Decode<Traits>(other_data, rows, depth + 1, &others, nullptr));
            size_t next_other = 0;
            for (uint32_t i = 0; i < rows; ++i) {
                if (is_common[i]) {
                    values->push_back(common);
                } else {
                    if (next_other >= others.size()) {
                        return Corrupt("mainly constant encoding is missing values");
                    }
                    values->push_back(others[next_other++]);
                }
            }
            return Status::OK();
        }
    }

    template <typename Traits>
    Status DecodeSparseBool(uint32_t rows, int32_t depth, ByteReader* reader,
                            std::vector<typename Traits::Value>* values) const {
        if constexpr (!Traits::kIsBool) {
            return Corrupt("sparse bool encoding requires the bool type");
        } else {
            PAIMON_ASSIGN_OR_RAISE(uint8_t sparse_value, BoolTraits::ReadValue(reader));
            std::vector<uint32_t> indices;
            const uint32_t max_indices =
                rows == std::numeric_limits<uint32_t>::max() ? rows : rows + 1;
            PAIMON_RETURN_NOT_OK(
                DecodeIntegers<uint32_t>(reader->Rest(), max_indices, depth + 1, &indices));
            const size_t base = values->size();
            values->insert(values->end(), rows, static_cast<uint8_t>(sparse_value ^ 1));
            for (uint32_t index : indices) {
                // The writer appends the row count as a terminator.
                if (index < rows) {
                    (*values)[base + index] = sparse_value;
                }
            }
            return Status::OK();
        }
    }

    template <typename Traits>
    Status DecodePrefixStrings(uint32_t rows, ByteReader* reader,
                               std::vector<typename Traits::Value>* values) const {
        if constexpr (!Traits::kIsString) {
            return Corrupt("prefix encoding requires the string type");
        } else {
            PAIMON_ASSIGN_OR_RAISE(uint32_t restart_interval, reader->Read<uint32_t>());
            if (restart_interval == 0) {
                return Corrupt("prefix encoding restart interval is 0");
            }
            const uint64_t restarts =
                (static_cast<uint64_t>(rows) + restart_interval - 1) / restart_interval;
            PAIMON_RETURN_NOT_OK(reader->ReadBytes(restarts * sizeof(uint32_t)).status());
            std::string buffer;
            std::vector<std::pair<size_t, size_t>> ranges;
            ranges.reserve(rows);
            size_t previous_offset = 0;
            size_t previous_length = 0;
            for (uint32_t i = 0; i < rows; ++i) {
                PAIMON_ASSIGN_OR_RAISE(uint32_t shared, reader->Read<uint32_t>());
                PAIMON_ASSIGN_OR_RAISE(std::string_view suffix, reader->ReadLengthPrefixed());
                if (shared > previous_length) {
                    return Corrupt("prefix encoding shares more bytes than the previous value");
                }
                const size_t offset = buffer.size();
                if (shared > 0) {
                    // Copy first: appending a range of the string to itself may reallocate it.
                    const std::string shared_prefix = buffer.substr(previous_offset, shared);
                    buffer.append(shared_prefix);
                }
                buffer.append(suffix.data(), suffix.size());
                previous_offset = offset;
                previous_length = shared + suffix.size();
                ranges.emplace_back(offset, previous_length);
            }
            std::string_view stored = decoder_.arena()->Add(std::move(buffer));
            for (const auto& [offset, length] : ranges) {
                values->push_back(stored.substr(offset, length));
            }
            return Status::OK();
        }
    }

    template <typename Traits>
    Status DecodeAlp(const EncodingPrefix& prefix, int32_t depth, ByteReader* reader,
                     std::vector<typename Traits::Value>* values) const {
        if constexpr (Traits::kIsBool || Traits::kIsString ||
                      (sizeof(typename Traits::Value) != sizeof(float) &&
                       sizeof(typename Traits::Value) != sizeof(double))) {
            return Corrupt("ALP encoding requires a floating point type");
        } else {
            using T = typename Traits::Value;
            if (!IsFloatingDataType(prefix.data_type)) {
                return Corrupt("ALP encoding requires a floating point type");
            }
            const uint32_t rows = prefix.row_count;
            PAIMON_ASSIGN_OR_RAISE(std::string_view control_bytes, reader->ReadBytes(3));
            const uint32_t control =
                static_cast<uint32_t>(static_cast<uint8_t>(control_bytes[0])) |
                (static_cast<uint32_t>(static_cast<uint8_t>(control_bytes[1])) << 8) |
                (static_cast<uint32_t>(static_cast<uint8_t>(control_bytes[2])) << 16);
            const uint32_t exponent = control & 0x1f;
            const uint32_t factor = (control >> 5) & 0x1f;
            const bool has_exceptions = ((control >> 16) & 1) != 0;
            if (exponent > kAlpMaxExponent || factor > kAlpMaxExponent) {
                return Corrupt("invalid ALP exponent or factor");
            }
            uint32_t exception_count = 0;
            if (has_exceptions) {
                PAIMON_ASSIGN_OR_RAISE(exception_count, reader->ReadVarint32());
            }
            PAIMON_ASSIGN_OR_RAISE(uint32_t encoded_size, reader->ReadVarint32());
            PAIMON_ASSIGN_OR_RAISE(std::string_view encoded_data, reader->ReadBytes(encoded_size));
            std::vector<uint64_t> encoded;
            PAIMON_RETURN_NOT_OK(DecodeIntegers<uint64_t>(encoded_data, rows, depth + 1, &encoded));
            if (encoded.size() != rows) {
                return Corrupt("ALP value count does not match the row count");
            }
            const size_t base = values->size();
            for (uint64_t zigzag : encoded) {
                const auto signed_value = static_cast<int64_t>((zigzag >> 1) ^ (~(zigzag & 1) + 1));
                const double decoded =
                    static_cast<double>(signed_value) * kPow10[factor] / kPow10[exponent];
                T bits;
                if constexpr (sizeof(T) == sizeof(float)) {
                    const auto narrowed = static_cast<float>(decoded);
                    std::memcpy(&bits, &narrowed, sizeof(bits));
                } else {
                    static_assert(sizeof(T) == sizeof(double));
                    std::memcpy(&bits, &decoded, sizeof(bits));
                }
                values->push_back(bits);
            }
            if (exception_count > 0) {
                if (exception_count > rows) {
                    return Corrupt("ALP exception count exceeds the row count");
                }
                PAIMON_ASSIGN_OR_RAISE(uint32_t positions_size, reader->ReadVarint32());
                PAIMON_ASSIGN_OR_RAISE(std::string_view positions_data,
                                       reader->ReadBytes(positions_size));
                PAIMON_ASSIGN_OR_RAISE(uint32_t exception_values_size, reader->ReadVarint32());
                PAIMON_ASSIGN_OR_RAISE(std::string_view exception_values_data,
                                       reader->ReadBytes(exception_values_size));
                std::vector<uint32_t> positions;
                PAIMON_RETURN_NOT_OK(DecodeIntegers<uint32_t>(positions_data, exception_count,
                                                              depth + 1, &positions));
                std::vector<T> exception_values;
                PAIMON_RETURN_NOT_OK(Decode<Traits>(exception_values_data, exception_count,
                                                    depth + 1, &exception_values, nullptr));
                if (positions.size() != exception_count ||
                    exception_values.size() != exception_count) {
                    return Corrupt("ALP exception counts do not match");
                }
                for (uint32_t i = 0; i < exception_count; ++i) {
                    if (positions[i] >= rows) {
                        return Corrupt("ALP exception position is out of range");
                    }
                    (*values)[base + positions[i]] = exception_values[i];
                }
            }
            return Status::OK();
        }
    }

    template <typename Traits>
    Status DecodeNullable(uint32_t rows, int32_t depth, ByteReader* reader,
                          std::vector<typename Traits::Value>* values,
                          std::vector<uint8_t>* non_nulls) const {
        using Value = typename Traits::Value;
        if (non_nulls == nullptr) {
            return Corrupt("unexpected nullable encoding in a non-nullable array");
        }
        PAIMON_ASSIGN_OR_RAISE(std::string_view values_data, reader->ReadLengthPrefixed());
        std::vector<uint8_t> present;
        PAIMON_RETURN_NOT_OK(
            Decode<BoolTraits>(reader->Rest(), rows, depth + 1, &present, nullptr));
        if (present.size() != rows) {
            return Corrupt("nullable flag count does not match the row count");
        }
        std::vector<Value> dense;
        PAIMON_RETURN_NOT_OK(Decode<Traits>(values_data, rows, depth + 1, &dense, nullptr));
        // Null rows keep the default value resize() gives them.
        const size_t base = values->size();
        values->resize(base + rows);
        Value* out = values->data() + base;
        const uint8_t* flags = present.data();
        const Value* dense_values = dense.data();
        const size_t dense_count = dense.size();
        size_t next = 0;
        for (uint32_t i = 0; i < rows; ++i) {
            if (flags[i] != 0) {
                if (next >= dense_count) {
                    return Corrupt("nullable encoding is missing values");
                }
                out[i] = dense_values[next++];
            }
        }
        if (next != dense.size()) {
            return Corrupt("nullable encoding has more values than non-null rows");
        }
        non_nulls->insert(non_nulls->end(), present.begin(), present.end());
        return Status::OK();
    }

    template <typename Traits>
    Status DecodeSentinel(uint32_t rows, int32_t depth, ByteReader* reader,
                          std::vector<typename Traits::Value>* values,
                          std::vector<uint8_t>* non_nulls) const {
        using Value = typename Traits::Value;
        if (non_nulls == nullptr) {
            return Corrupt("unexpected sentinel encoding in a non-nullable array");
        }
        PAIMON_RETURN_NOT_OK(reader->Read<uint32_t>().status());  // null count
        PAIMON_ASSIGN_OR_RAISE(std::string_view values_data, reader->ReadLengthPrefixed());
        PAIMON_ASSIGN_OR_RAISE(Value sentinel, Traits::ReadValue(reader));
        PAIMON_RETURN_NOT_OK(CheckEnd(*reader, "sentinel"));
        std::vector<Value> decoded;
        PAIMON_RETURN_NOT_OK(Decode<Traits>(values_data, rows, depth + 1, &decoded, nullptr));
        if (decoded.size() != rows) {
            return Corrupt("sentinel value count does not match the row count");
        }
        for (const Value& value : decoded) {
            const bool is_null = value == sentinel;
            values->push_back(is_null ? Value{} : value);
            non_nulls->push_back(is_null ? 0 : 1);
        }
        return Status::OK();
    }

    const Decoder& decoder_;
};

}  // namespace

Result<EncodingPrefix> Decoder::ReadPrefix(std::string_view data) const {
    ByteReader reader(data);
    PAIMON_ASSIGN_OR_RAISE(uint8_t encoding, reader.Read<uint8_t>());
    PAIMON_ASSIGN_OR_RAISE(uint8_t data_type, reader.Read<uint8_t>());
    EncodingPrefix prefix;
    prefix.encoding = static_cast<EncodingType>(encoding);
    prefix.data_type = static_cast<DataType>(data_type);
    if (varint_row_count_) {
        PAIMON_ASSIGN_OR_RAISE(prefix.row_count, reader.ReadVarint32());
    } else {
        PAIMON_ASSIGN_OR_RAISE(prefix.row_count, reader.Read<uint32_t>());
    }
    prefix.body = reader.Rest();
    return prefix;
}

template <typename T>
Status Decoder::DecodeNumeric(std::string_view data, uint32_t max_rows, std::vector<T>* values,
                              std::vector<uint8_t>* non_nulls) const {
    return DecoderImpl(*this).Decode<NumericTraits<T>>(data, max_rows, 0, values, non_nulls);
}

Status Decoder::DecodeBool(std::string_view data, uint32_t max_rows, std::vector<uint8_t>* values,
                           std::vector<uint8_t>* non_nulls) const {
    return DecoderImpl(*this).Decode<BoolTraits>(data, max_rows, 0, values, non_nulls);
}

Status Decoder::DecodeString(std::string_view data, uint32_t max_rows,
                             std::vector<std::string_view>* values,
                             std::vector<uint8_t>* non_nulls) const {
    return DecoderImpl(*this).Decode<StringTraits>(data, max_rows, 0, values, non_nulls);
}

template <typename T>
Status Decoder::DecodeNumericSelected(std::string_view data, uint32_t max_rows,
                                      RowSelection selection, std::vector<T>* values,
                                      std::vector<uint8_t>* non_nulls) const {
    return DecoderImpl(*this).DecodeSelected<NumericTraits<T>>(data, max_rows, 0, selection, values,
                                                               non_nulls, nullptr);
}

Status Decoder::DecodeBoolSelected(std::string_view data, uint32_t max_rows, RowSelection selection,
                                   std::vector<uint8_t>* values,
                                   std::vector<uint8_t>* non_nulls) const {
    return DecoderImpl(*this).DecodeSelected<BoolTraits>(data, max_rows, 0, selection, values,
                                                         non_nulls, nullptr);
}

Status Decoder::DecodeStringSelected(std::string_view data, uint32_t max_rows,
                                     RowSelection selection, std::vector<std::string_view>* values,
                                     std::vector<uint8_t>* non_nulls) const {
    return DecoderImpl(*this).DecodeSelected<StringTraits>(data, max_rows, 0, selection, values,
                                                           non_nulls, nullptr);
}

template <typename T>
Status Decoder::DecodeIntegers(std::string_view data, uint32_t max_rows,
                               std::vector<T>* values) const {
    return DecoderImpl(*this).DecodeIntegers<T>(data, max_rows, 0, values);
}

template Status Decoder::DecodeNumeric<uint8_t>(std::string_view, uint32_t, std::vector<uint8_t>*,
                                                std::vector<uint8_t>*) const;
template Status Decoder::DecodeNumeric<uint16_t>(std::string_view, uint32_t, std::vector<uint16_t>*,
                                                 std::vector<uint8_t>*) const;
template Status Decoder::DecodeNumeric<uint32_t>(std::string_view, uint32_t, std::vector<uint32_t>*,
                                                 std::vector<uint8_t>*) const;
template Status Decoder::DecodeNumeric<uint64_t>(std::string_view, uint32_t, std::vector<uint64_t>*,
                                                 std::vector<uint8_t>*) const;
template Status Decoder::DecodeNumericSelected<uint8_t>(std::string_view, uint32_t, RowSelection,
                                                        std::vector<uint8_t>*,
                                                        std::vector<uint8_t>*) const;
template Status Decoder::DecodeNumericSelected<uint16_t>(std::string_view, uint32_t, RowSelection,
                                                         std::vector<uint16_t>*,
                                                         std::vector<uint8_t>*) const;
template Status Decoder::DecodeNumericSelected<uint32_t>(std::string_view, uint32_t, RowSelection,
                                                         std::vector<uint32_t>*,
                                                         std::vector<uint8_t>*) const;
template Status Decoder::DecodeNumericSelected<uint64_t>(std::string_view, uint32_t, RowSelection,
                                                         std::vector<uint64_t>*,
                                                         std::vector<uint8_t>*) const;
template Status Decoder::DecodeIntegers<uint32_t>(std::string_view, uint32_t,
                                                  std::vector<uint32_t>*) const;
template Status Decoder::DecodeIntegers<uint64_t>(std::string_view, uint32_t,
                                                  std::vector<uint64_t>*) const;

}  // namespace paimon::nimble
