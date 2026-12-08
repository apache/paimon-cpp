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

// Unit tests of the Nimble building blocks: FlatBuffers metadata, encodings and compression.

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <numbers>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "arrow/api.h"
#include "gtest/gtest.h"
#include "paimon/format/column_stats.h"
#include "paimon/format/nimble/nimble_bytes.h"
#include "paimon/format/nimble/nimble_compression.h"
#include "paimon/format/nimble/nimble_decoder.h"
#include "paimon/format/nimble/nimble_encoder.h"
#include "paimon/format/nimble/nimble_flatbuffers.h"
#include "paimon/format/nimble/nimble_metadata.h"
#include "paimon/format/nimble/nimble_schema.h"
#include "paimon/format/nimble/nimble_stats.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::nimble::test {

namespace {

std::string Prefix(uint8_t encoding, DataType data_type, uint32_t rows) {
    std::string out;
    out.push_back(static_cast<char>(encoding));
    out.push_back(static_cast<char>(data_type));
    AppendValue<uint32_t>(&out, rows);
    return out;
}

std::string Prefix(EncodingType encoding, DataType data_type, uint32_t rows) {
    return Prefix(static_cast<uint8_t>(encoding), data_type, rows);
}

std::string TrivialUint32(const std::vector<uint32_t>& values) {
    std::string out =
        Prefix(EncodingType::kTrivial, DataType::kUint32, static_cast<uint32_t>(values.size()));
    out.push_back(static_cast<char>(CompressionType::kUncompressed));
    for (uint32_t value : values) {
        AppendValue<uint32_t>(&out, value);
    }
    return out;
}

std::string TrivialBool(const std::vector<uint8_t>& values) {
    std::string out =
        Prefix(EncodingType::kTrivial, DataType::kBool, static_cast<uint32_t>(values.size()));
    out.push_back(static_cast<char>(CompressionType::kUncompressed));
    std::string bitmap((values.size() + 7) / 8 + 7, '\0');
    for (size_t i = 0; i < values.size(); ++i) {
        if (values[i]) {
            bitmap[i / 8] = static_cast<char>(bitmap[i / 8] | (1 << (i % 8)));
        }
    }
    out.append(bitmap);
    return out;
}

EncodingType EncodingOf(std::string_view encoded) {
    return static_cast<EncodingType>(encoded[0]);
}

/// Rows 0, 3, 6 and so on, and the last row: the rows the selected decoders are checked on.
std::vector<uint32_t> SparseRows(size_t rows) {
    std::vector<uint32_t> selected;
    for (size_t row = 0; row < rows; row += 3) {
        selected.push_back(static_cast<uint32_t>(row));
    }
    if (rows > 0 && selected.back() != rows - 1) {
        selected.push_back(static_cast<uint32_t>(rows - 1));
    }
    return selected;
}

/// The middle third of `rows` rows, at least one if there are any: a contiguous selection, like a
/// batch of a stripe.
std::vector<uint32_t> ContiguousRows(size_t rows) {
    std::vector<uint32_t> selected;
    for (size_t row = rows / 3; row < std::max<size_t>(rows * 2 / 3, rows / 3 + 1); ++row) {
        if (row < rows) {
            selected.push_back(static_cast<uint32_t>(row));
        }
    }
    return selected;
}

RowSelection SelectionOf(const std::vector<uint32_t>& rows) {
    return RowSelection{rows.data(), rows.size()};
}

template <typename V>
std::vector<V> Gather(const std::vector<V>& values, const std::vector<uint32_t>& rows) {
    std::vector<V> gathered;
    for (uint32_t row : rows) {
        gathered.push_back(values[row]);
    }
    return gathered;
}

class NimbleEncodingTest : public ::testing::TestWithParam<CompressionType> {
 protected:
    CompressionOptions Options() const {
        CompressionOptions options;
        options.type = GetParam();
        return options;
    }

    template <typename T>
    void RoundTrip(DataType data_type, const std::vector<T>& values,
                   std::optional<EncodingType> expected = std::nullopt) {
        Encoder encoder(Options());
        ASSERT_OK_AND_ASSIGN(std::string encoded,
                             encoder.EncodeNumeric<T>(data_type, values.data(),
                                                      static_cast<uint32_t>(values.size())));
        if (expected) {
            ASSERT_EQ(*expected, EncodingOf(encoded));
        }
        DecodeArena arena;
        Decoder decoder(false, &arena);
        std::vector<T> decoded;
        std::vector<uint8_t> non_nulls;
        ASSERT_OK(decoder.DecodeNumeric<T>(encoded, static_cast<uint32_t>(values.size()), &decoded,
                                           &non_nulls));
        ASSERT_EQ(values, decoded);
        ASSERT_EQ(std::vector<uint8_t>(values.size(), 1), non_nulls);

        const std::vector<uint32_t> rows = SparseRows(values.size());
        std::vector<T> selected;
        std::vector<uint8_t> selected_non_nulls;
        ASSERT_OK(decoder.DecodeNumericSelected<T>(encoded, static_cast<uint32_t>(values.size()),
                                                   SelectionOf(rows), &selected,
                                                   &selected_non_nulls));
        ASSERT_EQ(Gather(values, rows), selected);
        ASSERT_EQ(std::vector<uint8_t>(rows.size(), 1), selected_non_nulls);

        const std::vector<uint32_t> range = ContiguousRows(values.size());
        std::vector<T> range_values;
        ASSERT_OK(decoder.DecodeNumericSelected<T>(encoded, static_cast<uint32_t>(values.size()),
                                                   SelectionOf(range), &range_values, nullptr));
        ASSERT_EQ(Gather(values, range), range_values);
    }
};

}  // namespace

TEST_P(NimbleEncodingTest, IntegerEncodingsRoundTrip) {
    RoundTrip<uint32_t>(DataType::kInt32, std::vector<uint32_t>(1000, 42), EncodingType::kConstant);

    std::vector<uint32_t> small_range;
    for (int32_t i = 0; i < 1000; ++i) {
        small_range.push_back(static_cast<uint32_t>(1000000 + (i * 7919) % 1000));
    }
    RoundTrip<uint32_t>(DataType::kInt32, small_range, EncodingType::kFixedBitWidth);
    // Packing 28 of 32 bits is smaller, but not by enough to outweigh Trivial's lower read factor,
    // so Trivial is written, like the reference writer.
    std::vector<uint32_t> wide_range;
    for (uint32_t i = 0; i < 1000; ++i) {
        wide_range.push_back((i * 2654435761u) & ((1u << 28) - 1));
    }
    RoundTrip<uint32_t>(DataType::kUint32, wide_range, EncodingType::kTrivial);
    // Small values with a few distinct 60-bit ones: a byte for most varints beats packing every
    // value to 61 bits or a dictionary entry per large value.
    std::vector<uint64_t> skewed;
    for (uint64_t i = 0; i < 1000; ++i) {
        skewed.push_back(i % 100 == 0 ? (1ULL << 60) + i : i % 100);
    }
    RoundTrip<uint64_t>(DataType::kUint64, skewed, EncodingType::kVarint);

    std::vector<uint32_t> runs;
    for (int32_t i = 0; i < 1000; ++i) {
        runs.push_back(static_cast<uint32_t>((i / 100) * 123456789));
    }
    RoundTrip<uint32_t>(DataType::kInt32, runs);

    std::vector<uint64_t> wide_dictionary;
    const uint64_t alphabet[] = {1ULL << 60, 7, 1ULL << 40, 99};
    for (int32_t i = 0; i < 1000; ++i) {
        wide_dictionary.push_back(alphabet[(i * 31) % 4]);
    }
    RoundTrip<uint64_t>(DataType::kInt64, wide_dictionary);

    std::vector<uint64_t> mainly_constant(1000, 5);
    mainly_constant[17] = 1ULL << 62;
    mainly_constant[500] = 3;
    RoundTrip<uint64_t>(DataType::kInt64, mainly_constant, EncodingType::kMainlyConstant);
    // Values a few apart are counted by their offset from the signed minimum, not hashed.
    std::vector<uint32_t> narrow_mainly_constant(1000, static_cast<uint32_t>(-3));
    for (size_t i = 0; i < narrow_mainly_constant.size(); i += 50) {
        narrow_mainly_constant[i] = static_cast<uint32_t>(-2);
    }
    RoundTrip<uint32_t>(DataType::kInt32, narrow_mainly_constant, EncodingType::kMainlyConstant);

    // Negative values use the signed range for the bit width.
    std::vector<uint16_t> negatives;
    for (int32_t i = -500; i < 500; ++i) {
        negatives.push_back(static_cast<uint16_t>(static_cast<int16_t>(i)));
    }
    RoundTrip<uint16_t>(DataType::kInt16, negatives, EncodingType::kFixedBitWidth);

    std::vector<uint8_t> bytes;
    for (int32_t i = 0; i < 300; ++i) {
        bytes.push_back(static_cast<uint8_t>(i * 13));
    }
    RoundTrip<uint8_t>(DataType::kInt8, bytes);
    RoundTrip<uint32_t>(DataType::kInt32, {});
    RoundTrip<uint32_t>(DataType::kInt32, {7});

    // Hundreds of distinct values, each repeated.
    std::vector<uint32_t> many_distinct;
    for (int32_t i = 0; i < 2000; ++i) {
        many_distinct.push_back(static_cast<uint32_t>((i * 7919) % 300) * 1000003u);
    }
    RoundTrip<uint32_t>(DataType::kUint32, many_distinct, EncodingType::kDictionary);

    // Every bit width, so packed values straddle 64-bit words at every offset.
    for (int32_t bits = 1; bits <= 64; ++bits) {
        SCOPED_TRACE(bits);
        const uint64_t mask = bits == 64 ? ~0ULL : (1ULL << bits) - 1;
        std::vector<uint64_t> packed;
        for (uint64_t i = 0; i < 301; ++i) {
            packed.push_back((i * 0x9e3779b97f4a7c15ULL) & mask);
        }
        packed.push_back(mask);
        RoundTrip<uint64_t>(DataType::kUint64, packed);
    }
}

TEST_P(NimbleEncodingTest, FloatingPointRoundTrip) {
    std::vector<uint64_t> doubles;
    for (int32_t i = 0; i < 500; ++i) {
        const double value = i % 3 == 0 ? std::nan("") : i * 0.25 - 17.5;
        uint64_t bits;
        std::memcpy(&bits, &value, sizeof(bits));
        doubles.push_back(bits);
    }
    RoundTrip<uint64_t>(DataType::kDouble, doubles);

    std::vector<uint32_t> floats;
    for (int32_t i = 0; i < 500; ++i) {
        const auto value = static_cast<float>(i % 4);
        uint32_t bits;
        std::memcpy(&bits, &value, sizeof(bits));
        floats.push_back(bits);
    }
    RoundTrip<uint32_t>(DataType::kFloat, floats);
}

TEST_P(NimbleEncodingTest, BoolEncodingsRoundTrip) {
    Encoder encoder(Options());
    DecodeArena arena;
    Decoder decoder(false, &arena);
    auto round_trip = [&](const std::vector<uint8_t>& values,
                          std::optional<EncodingType> expected) {
        const auto count = static_cast<uint32_t>(values.size());
        ASSERT_OK_AND_ASSIGN(std::string encoded, encoder.EncodeBool(values.data(), count));
        if (expected) {
            ASSERT_EQ(*expected, EncodingOf(encoded));
        }
        // The same bools as a bitmap, as the writer buffers them, encode the same. The bits past
        // the count are set and must not leak into the encoding.
        std::vector<uint8_t> bitmap((values.size() + 7) / 8 + 1, 0xff);
        PackBools(values.data(), values.size(), bitmap.data());
        if (values.size() % 8 != 0) {
            bitmap[values.size() / 8] =
                static_cast<uint8_t>(bitmap[values.size() / 8] | (0xff << (values.size() % 8)));
        }
        ASSERT_OK_AND_ASSIGN(std::string encoded_bitmap,
                             encoder.EncodeBoolBitmap(bitmap.data(), count));
        ASSERT_EQ(encoded, encoded_bitmap);
        std::vector<uint8_t> decoded;
        ASSERT_OK(
            decoder.DecodeBool(encoded, static_cast<uint32_t>(values.size()), &decoded, nullptr));
        ASSERT_EQ(values, decoded);
        const std::vector<uint32_t> rows = SparseRows(values.size());
        std::vector<uint8_t> selected;
        ASSERT_OK(decoder.DecodeBoolSelected(encoded, static_cast<uint32_t>(values.size()),
                                             SelectionOf(rows), &selected, nullptr));
        ASSERT_EQ(Gather(values, rows), selected);
    };
    round_trip(std::vector<uint8_t>(100, 1), EncodingType::kConstant);
    std::vector<uint8_t> sparse(10000, 0);
    sparse[3] = 1;
    sparse[9999] = 1;
    round_trip(sparse, EncodingType::kSparseBool);
    std::vector<uint8_t> mostly_true(10000, 1);
    mostly_true[5000] = 0;
    round_trip(mostly_true, EncodingType::kSparseBool);
    std::vector<uint8_t> runs;
    for (int32_t i = 0; i < 10000; ++i) {
        runs.push_back(static_cast<uint8_t>((i / 2500) % 2));
    }
    round_trip(runs, EncodingType::kRle);
    // Runs of 70 nulls and 30 values, the validity of a column with 70% nulls.
    std::vector<uint8_t> windows;
    for (int32_t i = 0; i < 100000; ++i) {
        windows.push_back(static_cast<uint8_t>(i % 100 >= 70));
    }
    round_trip(windows, EncodingType::kRle);
    std::vector<uint8_t> alternating;
    for (int32_t i = 0; i < 10003; ++i) {
        alternating.push_back(static_cast<uint8_t>(i % 2));
    }
    round_trip(alternating, EncodingType::kTrivial);
    std::vector<uint8_t> mixed;
    for (int32_t i = 0; i < 1000; ++i) {
        mixed.push_back(static_cast<uint8_t>((i * 7919 / 3) % 2));
    }
    round_trip(mixed, std::nullopt);
    round_trip({}, std::nullopt);
}

TEST_P(NimbleEncodingTest, StringEncodingsRoundTrip) {
    Encoder encoder(Options());
    DecodeArena arena;
    Decoder decoder(false, &arena);
    auto round_trip = [&](const std::vector<std::string>& strings,
                          std::optional<EncodingType> expected) {
        std::vector<std::string_view> values(strings.begin(), strings.end());
        const auto count = static_cast<uint32_t>(values.size());
        ASSERT_OK_AND_ASSIGN(std::string encoded, encoder.EncodeString(values.data(), count));
        if (expected) {
            ASSERT_EQ(*expected, EncodingOf(encoded));
        }
        // The same strings back to back, as the writer buffers them, encode the same.
        std::string data;
        std::vector<uint32_t> lengths;
        for (const std::string& value : strings) {
            data.append(value);
            lengths.push_back(static_cast<uint32_t>(value.size()));
        }
        StringBounds bounds;
        ASSERT_OK_AND_ASSIGN(std::string encoded_blob,
                             encoder.EncodeStringBlob(data, lengths.data(), count, &bounds));
        ASSERT_EQ(encoded, encoded_blob);
        if (!values.empty()) {
            ASSERT_EQ(*std::min_element(values.begin(), values.end()), bounds.min);
            ASSERT_EQ(*std::max_element(values.begin(), values.end()), bounds.max);
        }
        std::vector<std::string_view> decoded;
        ASSERT_OK(
            decoder.DecodeString(encoded, static_cast<uint32_t>(values.size()), &decoded, nullptr));
        ASSERT_EQ(values, decoded);
        const std::vector<uint32_t> rows = SparseRows(values.size());
        std::vector<std::string_view> selected;
        ASSERT_OK(decoder.DecodeStringSelected(encoded, static_cast<uint32_t>(values.size()),
                                               SelectionOf(rows), &selected, nullptr));
        ASSERT_EQ(Gather(values, rows), selected);
        const std::vector<uint32_t> range = ContiguousRows(values.size());
        std::vector<std::string_view> range_values;
        ASSERT_OK(decoder.DecodeStringSelected(encoded, static_cast<uint32_t>(values.size()),
                                               SelectionOf(range), &range_values, nullptr));
        ASSERT_EQ(Gather(values, range), range_values);
    };
    round_trip(std::vector<std::string>(50, "same"), EncodingType::kConstant);
    std::vector<std::string> low_cardinality;
    for (int32_t i = 0; i < 1000; ++i) {
        low_cardinality.push_back("category-" + std::to_string((i * 17) % 5) +
                                  std::string(30, 'x'));
    }
    round_trip(low_cardinality, EncodingType::kDictionary);
    // Hundreds of distinct values, each repeated.
    std::vector<std::string> many_distinct;
    for (int32_t i = 0; i < 2000; ++i) {
        many_distinct.push_back("value_" + std::to_string((i * 7919) % 500));
    }
    round_trip(many_distinct, EncodingType::kDictionary);
    // Long runs of distinct values are cheaper as runs than as a dictionary.
    std::vector<std::string> runs;
    for (int32_t i = 0; i < 1000; ++i) {
        runs.push_back("run-" + std::to_string(i / 100) + std::string(20, 'y'));
    }
    round_trip(runs, EncodingType::kRle);
    std::vector<std::string> unique;
    for (int32_t i = 0; i < 1000; ++i) {
        unique.push_back("value-" + std::to_string(i * 7919));
    }
    round_trip(unique, EncodingType::kTrivial);
    // Arrays this large are sampled before they are searched for a dictionary. Distinct values in
    // no order are Trivial without the search, also with lengths that are all the same.
    std::vector<std::string> sampled_unique;
    std::vector<std::string> sampled_fixed_width;
    for (int32_t i = 0; i < 10000; ++i) {
        sampled_unique.push_back("value_" + std::to_string(i));
        sampled_fixed_width.push_back("v" + std::to_string(100000 + (i * 7919) % 10000));
    }
    round_trip(sampled_unique, EncodingType::kTrivial);
    round_trip(sampled_fixed_width, EncodingType::kTrivial);
    // Every value twice, next to each other or far apart, or a few values repeated throughout:
    // the sample repeats, so the search runs and finds the dictionary.
    std::vector<std::string> sampled_adjacent_pairs;
    std::vector<std::string> sampled_scattered_pairs;
    std::vector<std::string> sampled_low_cardinality;
    for (int32_t i = 0; i < 10000; ++i) {
        sampled_adjacent_pairs.push_back("value_" + std::to_string(i / 2));
        sampled_scattered_pairs.push_back("value_" + std::to_string((i * 7919) % 5000));
        sampled_low_cardinality.push_back("value_" + std::to_string((i * 7919) % 500));
    }
    round_trip(sampled_adjacent_pairs, EncodingType::kDictionary);
    round_trip(sampled_scattered_pairs, EncodingType::kDictionary);
    round_trip(sampled_low_cardinality, EncodingType::kDictionary);
    // Sorted distinct values, as the keys of a sorted file, are Trivial without looking for a
    // dictionary, in either order and with values that are prefixes of the next.
    std::vector<std::string> ascending;
    for (int32_t i = 0; i < 1000; ++i) {
        ascending.push_back("key_" + std::to_string(10000 + i));
    }
    round_trip(ascending, EncodingType::kTrivial);
    round_trip(std::vector<std::string>(ascending.rbegin(), ascending.rend()),
               EncodingType::kTrivial);
    round_trip({"", "a", "ab", "abc", "b"}, EncodingType::kTrivial);
    round_trip({"b", "abc", "ab", "a", ""}, EncodingType::kTrivial);
    // One repeat breaks the order, and the bounds come from both ends.
    round_trip({"a", "b", "b", "c"}, std::nullopt);
    round_trip({"m", "z", "a", "q", "a", "z"}, std::nullopt);
    round_trip({"single"}, EncodingType::kConstant);
    round_trip({"", "a", "", "bc"}, std::nullopt);
    round_trip({"", ""}, EncodingType::kConstant);
    round_trip({}, std::nullopt);
    // Lengths that do not add up to the data are rejected, short or past its end.
    const std::vector<uint32_t> lengths = {1, 2};
    ASSERT_NOK(encoder.EncodeStringBlob("abcd", lengths.data(), 2));
    ASSERT_NOK(encoder.EncodeStringBlob("ab", lengths.data(), 2));
    const std::vector<uint32_t> first_too_long = {3, 0};
    ASSERT_NOK(encoder.EncodeStringBlob("ab", first_too_long.data(), 2));
}

TEST_P(NimbleEncodingTest, NullableRoundTrip) {
    Encoder encoder(Options());
    const std::vector<uint32_t> values = {10, 20, 30};
    const std::vector<uint8_t> non_nulls = {1, 0, 1, 0, 0, 1};
    ASSERT_OK_AND_ASSIGN(std::string encoded_values,
                         encoder.EncodeNumeric<uint32_t>(DataType::kInt32, values.data(), 3));
    ASSERT_OK_AND_ASSIGN(
        std::string encoded,
        encoder.EncodeNullable(DataType::kInt32, encoded_values, non_nulls.data(), 6));
    ASSERT_EQ(EncodingType::kNullable, EncodingOf(encoded));
    // The same flags as a bitmap encode the same.
    const uint8_t non_null_bitmap = 0b100101;
    ASSERT_OK_AND_ASSIGN(
        std::string encoded_bitmap,
        encoder.EncodeNullableBitmap(DataType::kInt32, encoded_values, &non_null_bitmap, 6));
    ASSERT_EQ(encoded, encoded_bitmap);
    DecodeArena arena;
    Decoder decoder(false, &arena);
    std::vector<uint32_t> decoded;
    std::vector<uint8_t> decoded_non_nulls;
    ASSERT_OK(decoder.DecodeNumeric<uint32_t>(encoded, 6, &decoded, &decoded_non_nulls));
    ASSERT_EQ(std::vector<uint32_t>({10, 0, 20, 0, 0, 30}), decoded);
    ASSERT_EQ(non_nulls, decoded_non_nulls);
    // A nullable array cannot be decoded where nulls are not allowed.
    std::vector<uint32_t> ignored;
    ASSERT_NOK(decoder.DecodeNumeric<uint32_t>(encoded, 6, &ignored, nullptr));

    const std::vector<uint32_t> rows = {1, 2, 5};
    std::vector<uint32_t> selected;
    std::vector<uint8_t> selected_non_nulls;
    ASSERT_OK(decoder.DecodeNumericSelected<uint32_t>(encoded, 6, SelectionOf(rows), &selected,
                                                      &selected_non_nulls));
    ASSERT_EQ(std::vector<uint32_t>({0, 20, 30}), selected);
    ASSERT_EQ(std::vector<uint8_t>({0, 1, 1}), selected_non_nulls);
    ASSERT_NOK(
        decoder.DecodeNumericSelected<uint32_t>(encoded, 6, SelectionOf(rows), &ignored, nullptr));
    // A selected row beyond the array is corrupt rather than read.
    const std::vector<uint32_t> beyond = {6};
    ASSERT_NOK(decoder.DecodeNumericSelected<uint32_t>(encoded, 6, SelectionOf(beyond), &ignored,
                                                       &selected_non_nulls));
}

INSTANTIATE_TEST_SUITE_P(Compressions, NimbleEncodingTest,
                         ::testing::Values(CompressionType::kUncompressed, CompressionType::kZstd,
                                           CompressionType::kLz4));

TEST(NimbleBytesTest, PacksAndUnpacksBoolsAtAnyBitOffset) {
    std::vector<uint8_t> values;
    for (int32_t i = 0; i < 203; ++i) {
        values.push_back(static_cast<uint8_t>((i * 7919 / 5) % 2));
    }
    std::vector<uint8_t> bitmap((values.size() + 7) / 8 + 1, 0xff);
    PackBools(values.data(), values.size(), bitmap.data());
    for (size_t i = 0; i < values.size(); ++i) {
        ASSERT_EQ(values[i], (bitmap[i / 8] >> (i % 8)) & 1) << i;
    }
    // Bits past the last value of the last byte are cleared, and the byte after is not written.
    ASSERT_EQ(0, bitmap[values.size() / 8] >> (values.size() % 8));
    ASSERT_EQ(0xff, bitmap.back());
    // A non-zero byte other than 1 is true.
    const uint8_t loose[] = {0, 2, 255, 0};
    uint8_t loose_bitmap = 0xff;
    PackBools(loose, 4, &loose_bitmap);
    ASSERT_EQ(0x06, loose_bitmap);

    for (uint64_t offset : {0, 1, 7, 8, 13}) {
        for (uint64_t count : {0, 1, 5, 8, 9, 64, 190}) {
            SCOPED_TRACE(std::to_string(offset) + "+" + std::to_string(count));
            std::vector<uint8_t> unpacked(count + 1, 0xee);
            UnpackBools(bitmap.data(), offset, count, unpacked.data());
            for (uint64_t i = 0; i < count; ++i) {
                ASSERT_EQ(values[offset + i], unpacked[i]) << i;
            }
            ASSERT_EQ(0xee, unpacked[count]);
        }
    }
}

TEST(NimbleDecoderTest, DecodesVarintAndDelta) {
    DecodeArena arena;
    Decoder decoder(false, &arena);
    // Varint: baseline 100, then 0, 1, 300 as LEB128.
    std::string varint = Prefix(EncodingType::kVarint, DataType::kUint32, 3);
    AppendValue<uint32_t>(&varint, 100);
    AppendVarint(&varint, 0);
    AppendVarint(&varint, 1);
    AppendVarint(&varint, 300);
    std::vector<uint32_t> values;
    ASSERT_OK(decoder.DecodeNumeric<uint32_t>(varint, 3, &values, nullptr));
    ASSERT_EQ(std::vector<uint32_t>({100, 101, 400}), values);

    // The reference reader also reads Float and Double varints, offsets from the bits of the
    // baseline, which the Paimon writer does not produce.
    const auto one = std::bit_cast<uint64_t>(1.0);
    const auto one_and_a_half = std::bit_cast<uint64_t>(1.5);
    std::string double_varint = Prefix(EncodingType::kVarint, DataType::kDouble, 2);
    AppendValue<uint64_t>(&double_varint, one);
    AppendVarint(&double_varint, one_and_a_half - one);
    AppendVarint(&double_varint, 0);
    std::vector<uint64_t> double_bits;
    ASSERT_OK(decoder.DecodeNumeric<uint64_t>(double_varint, 2, &double_bits, nullptr));
    ASSERT_EQ(std::vector<uint64_t>({one_and_a_half, one}), double_bits);

    // Delta: 1 2 4 | 1 2 (restatements at rows 0 and 3).
    const std::string deltas = TrivialUint32({1, 2, 1});
    const std::string restatements = TrivialUint32({1, 1});
    std::string delta = Prefix(EncodingType::kDelta, DataType::kUint32, 5);
    AppendValue<uint32_t>(&delta, static_cast<uint32_t>(deltas.size()));
    AppendValue<uint32_t>(&delta, static_cast<uint32_t>(restatements.size()));
    delta += deltas + restatements + TrivialBool({1, 0, 0, 1, 0});
    values.clear();
    ASSERT_OK(decoder.DecodeNumeric<uint32_t>(delta, 5, &values, nullptr));
    ASSERT_EQ(std::vector<uint32_t>({1, 2, 4, 1, 2}), values);
}

TEST(NimbleDecoderTest, DecodesPrefixAndSentinel) {
    DecodeArena arena;
    Decoder decoder(false, &arena);
    std::string prefix = Prefix(EncodingType::kPrefix, DataType::kString, 3);
    AppendValue<uint32_t>(&prefix, 2);  // restart interval
    AppendValue<uint32_t>(&prefix, 0);  // restart offsets
    AppendValue<uint32_t>(&prefix, 0);
    auto entry = [&](uint32_t shared, std::string_view suffix) {
        AppendValue<uint32_t>(&prefix, shared);
        ASSERT_OK(AppendLengthPrefixed(&prefix, suffix));
    };
    entry(0, "apple");
    entry(3, "ly");
    entry(0, "banana");
    std::vector<std::string_view> strings;
    ASSERT_OK(decoder.DecodeString(prefix, 3, &strings, nullptr));
    ASSERT_EQ(std::vector<std::string_view>({"apple", "apply", "banana"}), strings);

    const std::string sentineled = TrivialUint32({5, 0xFFFFFFFF, 7});
    std::string sentinel = Prefix(EncodingType::kSentinel, DataType::kInt32, 3);
    AppendValue<uint32_t>(&sentinel, 1);
    AppendValue<uint32_t>(&sentinel, static_cast<uint32_t>(sentineled.size()));
    sentinel += sentineled;
    AppendValue<uint32_t>(&sentinel, 0xFFFFFFFF);
    std::vector<uint32_t> values;
    std::vector<uint8_t> non_nulls;
    ASSERT_OK(decoder.DecodeNumeric<uint32_t>(sentinel, 3, &values, &non_nulls));
    ASSERT_EQ(std::vector<uint32_t>({5, 0, 7}), values);
    ASSERT_EQ(std::vector<uint8_t>({1, 0, 1}), non_nulls);
}

TEST(NimbleDecoderTest, DecodesAlpWithExceptions) {
    DecodeArena arena;
    Decoder decoder(false, &arena);
    // Values 1.25, -0.5 and an exception (pi): encoded as zigzag(125), zigzag(-50) with
    // exponent 2 and factor 0.
    std::string encoded_values = Prefix(EncodingType::kTrivial, DataType::kUint64, 3);
    encoded_values.push_back(0);
    AppendValue<uint64_t>(&encoded_values, 250);
    AppendValue<uint64_t>(&encoded_values, 99);
    AppendValue<uint64_t>(&encoded_values, 0);
    const std::string positions = TrivialUint32({2});
    std::string exceptions = Prefix(EncodingType::kTrivial, DataType::kDouble, 1);
    exceptions.push_back(0);
    const double pi = std::numbers::pi;
    AppendValue<double>(&exceptions, pi);

    std::string alp = Prefix(EncodingType::kAlp, DataType::kDouble, 3);
    const uint32_t control = 2 | (0 << 5) | (1u << 16);
    alp.push_back(static_cast<char>(control & 0xff));
    alp.push_back(static_cast<char>((control >> 8) & 0xff));
    alp.push_back(static_cast<char>((control >> 16) & 0xff));
    AppendVarint(&alp, 1);
    AppendVarint(&alp, encoded_values.size());
    alp += encoded_values;
    AppendVarint(&alp, positions.size());
    alp += positions;
    AppendVarint(&alp, exceptions.size());
    alp += exceptions;

    std::vector<uint64_t> bits;
    ASSERT_OK(decoder.DecodeNumeric<uint64_t>(alp, 3, &bits, nullptr));
    ASSERT_EQ(3u, bits.size());
    double decoded[3];
    std::memcpy(decoded, bits.data(), sizeof(decoded));
    ASSERT_DOUBLE_EQ(1.25, decoded[0]);
    ASSERT_DOUBLE_EQ(-0.5, decoded[1]);
    ASSERT_EQ(pi, decoded[2]);
}

TEST(NimbleDecoderTest, DecodesVarintRowCounts) {
    DecodeArena arena;
    Decoder decoder(/*varint_row_count=*/true, &arena);
    std::string constant;
    constant.push_back(static_cast<char>(EncodingType::kConstant));
    constant.push_back(static_cast<char>(DataType::kInt64));
    AppendVarint(&constant, 300);
    AppendValue<uint64_t>(&constant, 9);
    std::vector<uint64_t> values;
    ASSERT_OK(decoder.DecodeNumeric<uint64_t>(constant, 300, &values, nullptr));
    ASSERT_EQ(std::vector<uint64_t>(300, 9), values);
}

TEST(NimbleDecoderTest, RejectsCorruptData) {
    DecodeArena arena;
    Decoder decoder(false, &arena);
    const std::string valid = TrivialUint32({1, 2, 3});
    std::vector<uint32_t> values;
    // Truncated.
    ASSERT_NOK(
        decoder.DecodeNumeric<uint32_t>(valid.substr(0, valid.size() - 1), 3, &values, nullptr));
    // More rows than allowed.
    values.clear();
    ASSERT_NOK(decoder.DecodeNumeric<uint32_t>(valid, 2, &values, nullptr));
    // Wrong width.
    std::vector<uint64_t> wide;
    ASSERT_NOK(decoder.DecodeNumeric<uint64_t>(valid, 3, &wide, nullptr));
    // Dictionary index out of range.
    const std::string alphabet = TrivialUint32({7});
    std::string dictionary = Prefix(EncodingType::kDictionary, DataType::kUint32, 2);
    ASSERT_OK(AppendLengthPrefixed(&dictionary, alphabet));
    dictionary += TrivialUint32({0, 1});
    values.clear();
    ASSERT_NOK(decoder.DecodeNumeric<uint32_t>(dictionary, 2, &values, nullptr));
    // Encodings the decoder lacks fail with NotImplemented, naming the encoding.
    const std::string elias_fano = Prefix(uint8_t{24}, DataType::kUint32, 0);
    values.clear();
    Status status = decoder.DecodeNumeric<uint32_t>(elias_fano, 0, &values, nullptr);
    ASSERT_TRUE(status.IsNotImplemented()) << status.ToString();
    ASSERT_NOK_WITH_MSG(status, "Nimble encoding type 24 (EliasFano) is not supported");
    // The last encoding the reference implementation defines is named too.
    const std::string mainly_integer = Prefix(uint8_t{31}, DataType::kUint32, 0);
    values.clear();
    ASSERT_NOK_WITH_MSG(decoder.DecodeNumeric<uint32_t>(mainly_integer, 0, &values, nullptr),
                        "Nimble encoding type 31 (MainlyInteger) is not supported");
    const std::string unknown = Prefix(uint8_t{99}, DataType::kUint32, 0);
    values.clear();
    ASSERT_NOK_WITH_MSG(decoder.DecodeNumeric<uint32_t>(unknown, 0, &values, nullptr),
                        "Nimble encoding type 99 (unknown) is not supported");
}

TEST(NimbleMetadataTest, FooterAndStripesRoundTrip) {
    Footer footer;
    footer.row_count = 123;
    footer.stripes = MetadataSection{100, 20, CompressionType::kUncompressed, 20};
    footer.stripe_groups.push_back(MetadataSection{50, 10, CompressionType::kZstd, 40});
    footer.optional_sections["columnar.schema"] =
        MetadataSection{1ULL << 33, 7, CompressionType::kUncompressed, 7};
    ASSERT_OK_AND_ASSIGN(Footer parsed, ParseFooter(SerializeFooter(footer)));
    ASSERT_EQ(123u, parsed.row_count);
    ASSERT_TRUE(parsed.stripes);
    ASSERT_EQ(100u, parsed.stripes->offset);
    ASSERT_EQ(20u, parsed.stripes->size);
    ASSERT_EQ(1u, parsed.stripe_groups.size());
    ASSERT_EQ(CompressionType::kZstd, parsed.stripe_groups[0].compression);
    ASSERT_EQ(40u, parsed.stripe_groups[0].uncompressed_size);
    ASSERT_EQ(1ULL << 33, parsed.optional_sections.at("columnar.schema").offset);

    StripesInfo stripes;
    stripes.row_counts = {10, 20};
    stripes.offsets = {0, 1ULL << 35};
    stripes.sizes = {5, 6};
    stripes.group_indices = {0, 0};
    ASSERT_OK_AND_ASSIGN(StripesInfo parsed_stripes, ParseStripes(SerializeStripes(stripes)));
    ASSERT_EQ(stripes.row_counts, parsed_stripes.row_counts);
    ASSERT_EQ(stripes.offsets, parsed_stripes.offsets);
    ASSERT_EQ(stripes.group_indices, parsed_stripes.group_indices);

    Postscript postscript;
    postscript.footer_size = 77;
    postscript.footer_compression = CompressionType::kZstd;
    postscript.checksum = 0x1122334455667788ULL;
    const std::string serialized = SerializePostscript(postscript);
    ASSERT_EQ(kPostscriptSize, serialized.size());
    ASSERT_OK_AND_ASSIGN(Postscript parsed_postscript, ParsePostscript(serialized));
    ASSERT_EQ(77u, parsed_postscript.footer_size);
    ASSERT_EQ(CompressionType::kZstd, parsed_postscript.footer_compression);
    ASSERT_EQ(0x1122334455667788ULL, parsed_postscript.checksum);
    ASSERT_NOK(ParsePostscript(std::string(kPostscriptSize, '\0')));
    ASSERT_NOK(ParseFooter("\x01\x02"));
}

TEST(NimbleMetadataTest, ParsesStripeGroupLayouts) {
    // Raw layout: stripe-major offsets and sizes of 2 stripes of 3 streams.
    const std::vector<uint32_t> offsets = {0, 10, 0, 0, 5, 9};
    const std::vector<uint32_t> sizes = {10, 7, 0, 5, 4, 3};
    const std::string raw_group = SerializeRawStripeGroup(2, offsets, sizes);
    ASSERT_OK_AND_ASSIGN(StripeGroupLayout raw, ParseStripeGroup(raw_group, 2));
    ASSERT_EQ(3u, raw.stream_count);
    ASSERT_EQ(offsets, raw.offsets);
    ASSERT_EQ(sizes, raw.sizes);
    ASSERT_NOK(ParseStripeGroup(raw_group, 3));

    // Stream-major layout of 2 stripes: stream 0 has data in both stripes, stream 1 only in the
    // stripes its stripe list `stream1_stripes` names and stream 2 in none.
    auto stream_major_group = [](const std::string& stream1_stripes) {
        FlatBuilder builder;
        auto encoded_stream = [&builder](const std::string& encoded) {
            const FlatBuilder::Offset data = encoded.empty() ? 0 : builder.CreateBytes(encoded);
            builder.StartTable();
            builder.AddOffset(0, data);
            return builder.EndTable();
        };
        const std::vector<FlatBuilder::Offset> stream_offsets = {
            encoded_stream(TrivialUint32({0, 0})), encoded_stream(TrivialUint32({4})),
            encoded_stream("")};
        const std::vector<FlatBuilder::Offset> stream_sizes = {
            encoded_stream(TrivialUint32({4, 6})), encoded_stream(TrivialUint32({2})),
            encoded_stream("")};
        const std::vector<FlatBuilder::Offset> stream_stripes = {
            encoded_stream(""), encoded_stream(stream1_stripes), encoded_stream("")};
        const FlatBuilder::Offset offsets_vector = builder.CreateOffsetVector(stream_offsets);
        const FlatBuilder::Offset sizes_vector = builder.CreateOffsetVector(stream_sizes);
        const FlatBuilder::Offset stripes_vector = builder.CreateOffsetVector(stream_stripes);
        // StreamMajorStripeGroup: stripe_count (field 0), stream_count (field 1), stream_offsets
        // (field 2), stream_sizes (field 3) and stream_stripes (field 5).
        builder.StartTable();
        builder.AddScalar<uint32_t>(0, 2, 0);
        builder.AddScalar<uint32_t>(1, 3, 0);
        builder.AddOffset(2, offsets_vector);
        builder.AddOffset(3, sizes_vector);
        builder.AddOffset(5, stripes_vector);
        builder.Finish(builder.EndTable(), kStreamMajorLayoutIdentifier);
        return builder.Release();
    };
    ASSERT_OK_AND_ASSIGN(StripeGroupLayout stream_major,
                         ParseStripeGroup(stream_major_group(TrivialUint32({1})), 2));
    ASSERT_EQ(3u, stream_major.stream_count);
    ASSERT_EQ(std::vector<uint32_t>({0, 0, 0, 0, 4, 0}), stream_major.offsets);
    ASSERT_EQ(std::vector<uint32_t>({4, 0, 0, 6, 2, 0}), stream_major.sizes);

    // A stripe list in an encoding the decoder lacks, such as EliasFano, fails with
    // NotImplemented naming the stream.
    const Status status =
        ParseStripeGroup(stream_major_group(Prefix(uint8_t{24}, DataType::kUint32, 1)), 2).status();
    ASSERT_TRUE(status.IsNotImplemented()) << status.ToString();
    ASSERT_NOK_WITH_MSG(status, "stripe list of stream 1");
    ASSERT_NOK_WITH_MSG(status, "EliasFano");
}

TEST(NimbleMetadataTest, SchemaRoundTrip) {
    auto schema = arrow::schema(
        {arrow::field("id", arrow::int64()),
         arrow::field("ts", arrow::timestamp(arrow::TimeUnit::NANO)),
         arrow::field("tags", arrow::list(arrow::utf8())),
         arrow::field("attrs", arrow::map(arrow::utf8(), arrow::int32())),
         arrow::field("nested", arrow::struct_({arrow::field("a", arrow::boolean())}))});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<SchemaNode> root, BuildSchemaTree(*schema));
    const std::vector<SchemaNodeInfo> nodes = FlattenSchemaTree(*root);
    // Every node owns one stream, so offsets follow the node order.
    for (size_t i = 0; i < nodes.size(); ++i) {
        ASSERT_EQ(i, nodes[i].offset);
    }
    ASSERT_OK_AND_ASSIGN(std::vector<SchemaNodeInfo> parsed_nodes,
                         ParseSchema(SerializeSchema(nodes)));
    ASSERT_EQ(nodes.size(), parsed_nodes.size());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<SchemaNode> parsed, ParseSchemaTree(parsed_nodes));
    ASSERT_EQ(5u, parsed->children.size());
    ASSERT_EQ("ts", parsed->children[1]->name);
    ASSERT_EQ(Kind::kTimestampMicroNano, parsed->children[1]->kind);
    ASSERT_EQ(root->children[1]->nanos_offset, parsed->children[1]->nanos_offset);
    ASSERT_OK(CheckArrowType(arrow::struct_(schema->fields()), *parsed));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::Schema> inferred, InferArrowSchema(*parsed));
    ASSERT_EQ(arrow::Type::MAP, inferred->field(3)->type()->id());

    ASSERT_NOK(BuildSchemaTree(*arrow::schema({arrow::field("d", arrow::decimal128(38, 2))})));
    ASSERT_NOK(BuildSchemaTree(*arrow::schema({arrow::field("l", arrow::large_utf8())})));
}

TEST(NimbleMetadataTest, MetadataAndPropertiesRoundTrip) {
    const MetadataEntries entries = {{"k1", "v1"}, {"k2", std::string("\0binary", 7)}};
    ASSERT_OK_AND_ASSIGN(MetadataEntries parsed, ParseMetadata(SerializeMetadata(entries)));
    ASSERT_EQ(entries, parsed);

    // FileProperties: compact_encoding (field 2) holding row_count (field 0),
    // has_top_level_nulls (field 5) and required_features (field 6).
    auto serialize_properties = [](uint8_t compact_row_count, std::string_view required_features) {
        FlatBuilder builder;
        const FlatBuilder::Offset features = builder.CreateBytes(required_features);
        builder.StartTable();
        builder.AddScalar<uint8_t>(0, compact_row_count, 0);
        const FlatBuilder::Offset compact_encoding = builder.EndTable();
        builder.StartTable();
        builder.AddOffset(2, compact_encoding);
        builder.AddScalar<uint8_t>(5, 1, 0);
        builder.AddOffset(6, features);
        builder.Finish(builder.EndTable());
        return builder.Release();
    };
    ASSERT_OK_AND_ASSIGN(FileProperties properties,
                         ParseFileProperties(serialize_properties(1, std::string(2, '\0'))));
    ASSERT_TRUE(properties.compact_row_count);
    ASSERT_TRUE(properties.has_top_level_nulls);
    // A file requiring an unknown feature is rejected.
    ASSERT_NOK(ParseFileProperties(serialize_properties(0, "\x01")));
}

namespace {

/// The paimon statistics of the only column of `schema`, from the statistics of its value stream
/// in a stripe of `rows` rows. Stream 0 is the root nulls stream and stream 1 the column values.
Result<std::shared_ptr<ColumnStats>> SingleColumnStats(const std::shared_ptr<arrow::Schema>& schema,
                                                       const StreamStripeStats& values,
                                                       uint64_t rows) {
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> root, BuildSchemaTree(*schema));
    StripeStats stripe;
    stripe.rows = rows;
    stripe.available = true;
    stripe.streams = {StreamStripeStats(), values};
    PAIMON_ASSIGN_OR_RAISE(ColumnStatsVector column_stats,
                           BuildColumnStats(*schema, *root, {stripe}));
    return column_stats.at(0);
}

}  // namespace

TEST(NimbleStatsTest, ConvertsBounds) {
    // String bounds are cut to kMaxChunkStringStatSize bytes, the maximum rounded up; a maximum
    // that cannot be rounded up leaves no bounds.
    std::string min(100, 'a');
    std::string max(100, 'b');
    ASSERT_TRUE(TruncateStringBounds(&min, &max));
    ASSERT_EQ(std::string(kMaxChunkStringStatSize, 'a'), min);
    ASSERT_EQ(std::string(kMaxChunkStringStatSize - 1, 'b') + "c", max);
    std::string all_ff_min = "a";
    std::string all_ff_max(100, '\xff');
    ASSERT_FALSE(TruncateStringBounds(&all_ff_min, &all_ff_max));

    // A writer may record either zero as the bound of a chunk holding both, such as a maximum of
    // -0.0 for [-0.0, +0.0]. Paimon orders the zeros apart, so the bounds widen to cover both.
    StreamStripeStats values;
    values.present = true;
    values.rows = 2;
    values.min = ChunkBound(0.0);
    values.max = ChunkBound(-0.0);
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<ColumnStats> column_stats,
        SingleColumnStats(arrow::schema({arrow::field("x", arrow::float64())}), values, 2));
    const auto& doubles = dynamic_cast<const DoubleColumnStats&>(*column_stats);
    ASSERT_TRUE(doubles.Min() && std::signbit(*doubles.Min()));
    ASSERT_TRUE(doubles.Max() && !std::signbit(*doubles.Max()));
}

TEST(NimbleStatsTest, LeavesNullCountsOfUnknownScopeUnknown) {
    // A ROW node's nulls stream stores its validity flags as plain bools, written only for a
    // stripe holding a null. Paimon and the reference writer with chunking count the false flags
    // as the stream's nulls, but the reference writer without chunking records none, so a present
    // nulls stream recording no null leaves the null count of the columns below it unknown, and
    // IS NULL cannot skip the stripe.
    const auto schema =
        arrow::schema({arrow::field("id", arrow::int64()),
                       arrow::field("s", arrow::struct_({arrow::field("x", arrow::int32())}))});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<SchemaNode> root, BuildSchemaTree(*schema));
    // Stream 0 holds the root nulls, 1 the ids, 2 the nulls of s and 3 its x values.
    ASSERT_EQ(0u, root->offset);
    ASSERT_EQ(1u, root->children[0]->offset);
    ASSERT_EQ(2u, root->children[1]->offset);
    ASSERT_EQ(3u, root->children[1]->children[0]->offset);

    using NullCounts = std::vector<std::optional<int64_t>>;
    const StreamStripeStats absent;
    auto stream = [](uint64_t rows, uint64_t null_count) {
        StreamStripeStats stats;
        stats.present = true;
        stats.rows = rows;
        stats.null_count = null_count;
        return stats;
    };
    // The null counts of id and s in a stripe of two rows with the statistics `streams`.
    auto null_counts = [&](std::vector<StreamStripeStats> streams) -> Result<NullCounts> {
        StripeStats stripe;
        stripe.rows = 2;
        stripe.available = true;
        stripe.streams = std::move(streams);
        PAIMON_ASSIGN_OR_RAISE(ColumnStatsVector column_stats,
                               BuildColumnStats(*schema, *root, {stripe}));
        NullCounts counts;
        for (const auto& column : column_stats) {
            counts.push_back(column->NullCount());
        }
        return counts;
    };

    // Without nulls streams no row of id or s is null.
    ASSERT_OK_AND_ASSIGN(NullCounts counts,
                         null_counts({absent, stream(2, 0), absent, stream(2, 0)}));
    ASSERT_EQ(NullCounts({0, 0}), counts);
    // Nested ROW: one of the two rows of s is null.
    ASSERT_OK_AND_ASSIGN(counts, null_counts({absent, stream(2, 0), stream(2, 1), stream(1, 0)}));
    ASSERT_EQ(NullCounts({0, 1}), counts);
    ASSERT_OK_AND_ASSIGN(counts, null_counts({absent, stream(2, 0), stream(2, 0), stream(1, 0)}));
    ASSERT_EQ(NullCounts({0, std::nullopt}), counts);
    // Root ROW: one of the two rows is null, so are its id and s.
    ASSERT_OK_AND_ASSIGN(counts, null_counts({stream(2, 1), stream(1, 0), absent, stream(1, 0)}));
    ASSERT_EQ(NullCounts({1, 1}), counts);
    ASSERT_OK_AND_ASSIGN(counts, null_counts({stream(2, 0), stream(1, 0), absent, stream(1, 0)}));
    ASSERT_EQ(NullCounts({std::nullopt, std::nullopt}), counts);
}

TEST(NimbleStatsTest, LeavesStatisticsThatDisagreeWithTheStripeUnknown) {
    const auto schema =
        arrow::schema({arrow::field("a", arrow::int32()), arrow::field("b", arrow::int32())});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<SchemaNode> root, BuildSchemaTree(*schema));
    auto stream = [](uint64_t rows, uint64_t null_count, int32_t min, int32_t max) {
        StreamStripeStats stats;
        stats.present = true;
        stats.rows = rows;
        stats.null_count = null_count;
        stats.min = ChunkBound(min);
        stats.max = ChunkBound(max);
        return stats;
    };
    // Stream 0 is the root nulls stream, 1 the values of a and 2 those of b.
    auto stripe = [](std::vector<StreamStripeStats> streams) {
        StripeStats result;
        result.rows = 2;
        result.available = true;
        result.streams = std::move(streams);
        return result;
    };
    // In stripe 0, the statistics of a cover one of its two rows, and those of b count more
    // nulls than rows. Stripe 1 agrees with its rows, and stripe 2 has no chunk statistics.
    StripeStats missing;
    missing.rows = 2;
    const std::vector<StripeStats> stripes = {
        stripe({StreamStripeStats(), stream(1, 0, 7, 7), stream(2, 3, 1, 1)}),
        stripe({StreamStripeStats(), stream(2, 1, 1, 5), stream(2, 0, 1, 5)}), missing};

    // Alone, stripe 0 leaves both columns unknown, naming the streams.
    ChunkStatsGaps gaps;
    ASSERT_OK_AND_ASSIGN(ColumnStatsVector first,
                         BuildColumnStats(*schema, *root, {stripes[0]}, &gaps));
    for (const auto& column : first) {
        const auto& ints = dynamic_cast<const IntColumnStats&>(*column);
        ASSERT_FALSE(ints.NullCount());
        ASSERT_FALSE(ints.Min());
        ASSERT_FALSE(ints.Max());
    }
    ASSERT_EQ(std::vector<bool>({true, true}), gaps.incomplete);
    ASSERT_EQ(2u, gaps.inconsistent.size());
    ASSERT_EQ(0u, gaps.inconsistent[0].stripe);
    ASSERT_EQ(1u, gaps.inconsistent[0].stream);
    ASSERT_EQ("its chunk statistics cover 1 rows of 2", gaps.inconsistent[0].reason);
    ASSERT_EQ(2u, gaps.inconsistent[1].stream);
    ASSERT_EQ("its chunk statistics count 3 nulls among 2 rows", gaps.inconsistent[1].reason);

    // Stripe 1 alone is complete.
    ASSERT_OK_AND_ASSIGN(ColumnStatsVector second,
                         BuildColumnStats(*schema, *root, {stripes[1]}, &gaps));
    ASSERT_EQ(std::vector<bool>({false, false}), gaps.incomplete);
    ASSERT_TRUE(gaps.inconsistent.empty());
    const auto& a = dynamic_cast<const IntColumnStats&>(*second[0]);
    ASSERT_EQ(std::optional<int64_t>(1), a.NullCount());
    ASSERT_EQ(std::optional<int32_t>(1), a.Min());
    ASSERT_EQ(std::optional<int32_t>(5), a.Max());

    // A stripe without chunk statistics leaves the file's columns incomplete too.
    ASSERT_OK_AND_ASSIGN(ColumnStatsVector all,
                         BuildColumnStats(*schema, *root, {stripes[1], stripes[2]}, &gaps));
    ASSERT_EQ(std::vector<bool>({true, true}), gaps.incomplete);
    ASSERT_TRUE(gaps.inconsistent.empty());
    ASSERT_FALSE(all[0]->NullCount());
}

namespace {

/// A StripeChunkStats table of two stripes of two streams: stream_count (field 0),
/// stream_chunk_counts (field 1), stream_chunk_rows (field 2) and, unless `with_null_counts` is
/// false as in files written before they were added, stream_chunk_null_counts (field 4). In
/// stripe 0, stream 0 has one chunk of 10 rows (2 null) and stream 1 has no data. In stripe 1,
/// stream 0 has chunks of 5 and 7 rows (1 and 3 null) and stream 1 one chunk of 12 rows.
std::string SerializeChunkStatsV1(bool with_null_counts) {
    FlatBuilder builder;
    const FlatBuilder::Offset chunk_counts =
        builder.CreateVector(std::vector<uint32_t>({1, 1, 3, 4}));
    const FlatBuilder::Offset chunk_rows =
        builder.CreateVector(std::vector<uint32_t>({10, 5, 12, 12}));
    const FlatBuilder::Offset null_counts =
        with_null_counts ? builder.CreateVector(std::vector<uint32_t>({2, 1, 3, 0})) : 0;
    builder.StartTable();
    builder.AddScalar<uint32_t>(0, 2, 0);
    builder.AddOffset(1, chunk_counts);
    builder.AddOffset(2, chunk_rows);
    builder.AddOffset(4, null_counts);
    builder.Finish(builder.EndTable());
    return builder.Release();
}

}  // namespace

TEST(NimbleStatsTest, ParsesChunkStatsV1) {
    const std::string serialized = SerializeChunkStatsV1(/*with_null_counts=*/true);
    DecodeArena arena;
    Decoder decoder(false, &arena);
    using GroupStats = std::vector<std::vector<StreamStripeStats>>;
    ASSERT_OK_AND_ASSIGN(GroupStats stats,
                         ParseChunkStatsGroup(serialized, /*v2=*/false, 2, decoder));
    ASSERT_EQ(2u, stats.size());
    ASSERT_TRUE(stats[0][0].present);
    ASSERT_EQ(10u, stats[0][0].rows);
    ASSERT_EQ(std::optional<uint64_t>(2), stats[0][0].null_count);
    // Version 1 carries no bounds.
    ASSERT_FALSE(stats[0][0].bounds_complete);
    ASSERT_FALSE(stats[0][1].present);
    ASSERT_EQ(12u, stats[1][0].rows);
    ASSERT_EQ(std::optional<uint64_t>(4), stats[1][0].null_count);
    ASSERT_EQ(12u, stats[1][1].rows);
    ASSERT_EQ(std::optional<uint64_t>(0), stats[1][1].null_count);
    // The chunk counts must cover every stripe and stream.
    ASSERT_NOK(ParseChunkStatsGroup(serialized, /*v2=*/false, 3, decoder));

    // Missing null counts are unknown, not every row: the 12-row chunk may hold values, so the
    // column statistics must not let IS NOT NULL skip the stripe.
    ASSERT_OK_AND_ASSIGN(GroupStats unknown,
                         ParseChunkStatsGroup(SerializeChunkStatsV1(/*with_null_counts=*/false),
                                              /*v2=*/false, 2, decoder));
    ASSERT_TRUE(unknown[1][1].present);
    ASSERT_EQ(12u, unknown[1][1].rows);
    ASSERT_FALSE(unknown[1][1].null_count);
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<ColumnStats> column_stats,
        SingleColumnStats(arrow::schema({arrow::field("id", arrow::int64())}), unknown[1][1], 12));
    ASSERT_FALSE(column_stats->NullCount());
}

TEST(NimbleStatsTest, NamesTheStreamOfChunkBoundsItCannotDecode) {
    // Chunk statistics v2 of one stripe and two streams of one chunk each, whose bounds stream 0
    // stores as Trivial and stream 1 in an encoding the decoder lacks.
    FlatBuilder builder;
    auto encoded_stream = [&builder](const std::string& encoded) {
        const FlatBuilder::Offset data = builder.CreateBytes(encoded);
        builder.StartTable();
        builder.AddOffset(0, data);
        return builder.EndTable();
    };
    const std::string elias_fano = Prefix(uint8_t{24}, DataType::kUint32, 1);
    const FlatBuilder::Offset chunk_counts = builder.CreateVector(std::vector<uint32_t>({1, 1}));
    const FlatBuilder::Offset chunk_rows = encoded_stream(TrivialUint32({3, 3}));
    const FlatBuilder::Offset null_counts = encoded_stream(TrivialUint32({0, 0}));
    const FlatBuilder::Offset mins = builder.CreateOffsetVector(
        {encoded_stream(TrivialUint32({1})), encoded_stream(elias_fano)});
    const FlatBuilder::Offset maxs = builder.CreateOffsetVector(
        {encoded_stream(TrivialUint32({5})), encoded_stream(elias_fano)});
    const FlatBuilder::Offset present = encoded_stream(TrivialBool({1, 1}));
    // StripeChunkStatsV2: stream_count (field 0), chunk_counts (field 1), chunk_rows (field 2),
    // chunk_null_counts (field 4), min_values (field 5), max_values (field 6) and
    // min_max_present (field 7).
    builder.StartTable();
    builder.AddScalar<uint32_t>(0, 2, 0);
    builder.AddOffset(1, chunk_counts);
    builder.AddOffset(2, chunk_rows);
    builder.AddOffset(4, null_counts);
    builder.AddOffset(5, mins);
    builder.AddOffset(6, maxs);
    builder.AddOffset(7, present);
    builder.Finish(builder.EndTable());

    DecodeArena arena;
    Decoder decoder(false, &arena);
    const Status status =
        ParseChunkStatsGroup(builder.Release(), /*v2=*/true, /*stripe_count=*/1, decoder).status();
    ASSERT_TRUE(status.IsNotImplemented()) << status.ToString();
    ASSERT_NOK_WITH_MSG(status, "bounds of stream 1: Nimble encoding type 24 (EliasFano)");
}

TEST(NimbleCompressionTest, RoundTripAndRejectCorrupt) {
    const std::string data(10000, 'z');
    for (CompressionType type : {CompressionType::kZstd, CompressionType::kLz4}) {
        CompressionOptions options;
        options.type = type;
        ASSERT_OK_AND_ASSIGN(std::optional<std::string> compressed, TryCompress(options, data));
        ASSERT_TRUE(compressed);
        ASSERT_OK_AND_ASSIGN(std::string decompressed, Decompress(type, *compressed));
        ASSERT_EQ(data, decompressed);
        ASSERT_NOK(Decompress(type, compressed->substr(0, compressed->size() / 2)));
    }
    CompressionOptions options;
    options.type = CompressionType::kZstd;
    ASSERT_OK_AND_ASSIGN(std::optional<std::string> incompressible, TryCompress(options, "ab"));
    ASSERT_FALSE(incompressible);
    // A block that does not shrink to the accept ratio is stored uncompressed.
    options.accept_ratio = 0.001;
    ASSERT_OK_AND_ASSIGN(std::optional<std::string> above_ratio, TryCompress(options, data));
    ASSERT_FALSE(above_ratio);
    // Inputs below 25 bytes for zstd and 12 for LZ4 are not compressed, however repetitive.
    options.accept_ratio = 1.0;
    ASSERT_OK_AND_ASSIGN(std::optional<std::string> small_zstd,
                         TryCompress(options, std::string(24, 'z')));
    ASSERT_FALSE(small_zstd);
    options.type = CompressionType::kLz4;
    ASSERT_OK_AND_ASSIGN(std::optional<std::string> small_lz4,
                         TryCompress(options, std::string(11, 'z')));
    ASSERT_FALSE(small_lz4);
    ASSERT_OK_AND_ASSIGN(CompressionType parsed, ParseCompressionType("ZSTD"));
    ASSERT_EQ(CompressionType::kZstd, parsed);
    ASSERT_NOK(ParseCompressionType("snappy"));
}

}  // namespace paimon::nimble::test
