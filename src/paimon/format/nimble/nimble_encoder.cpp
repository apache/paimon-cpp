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

#include "paimon/format/nimble/nimble_encoder.h"

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "arrow/util/bit_run_reader.h"
#include "arrow/util/bitmap_ops.h"
#include "paimon/format/nimble/nimble_bytes.h"

namespace paimon::nimble {

namespace {

/// Arrays nested at this depth or deeper only use Constant, Trivial and FixedBitWidth, or
/// SparseBool for bools, which bounds the encoding work and keeps nested arrays cheap to decode.
constexpr int32_t kMaxCascadeDepth = 1;
/// Readers of bit-packed data may load whole 64-bit words starting at the last value, so the
/// reference writer pads packed payloads (and bool bitmaps) with 7 zero bytes.
constexpr uint64_t kBitPackSlop = 7;
/// Dictionary and mainly-constant candidates are skipped for arrays with more distinct values.
constexpr size_t kMaxDistinctValues = 1 << 16;
/// Like the reference writer, integers spanning fewer values than this and than the row count
/// are counted in an array indexed by their offset from the minimum rather than hashed.
constexpr uint64_t kMaxDenseRangeSize = 4096;
/// Read factors of the reference writer's default encoding selection
/// (ManualEncodingSelectionPolicyFactory::defaultEncodingReadFactors): the cost of a candidate is
/// its estimated size times its factor, and the cheapest is written. Trivial decodes fastest and
/// compresses best, then FixedBitWidth; the other encodings have a factor of 1.
constexpr double kTrivialReadFactor = 0.7;
constexpr double kFixedBitWidthReadFactor = 0.9;

/// The cost of a candidate encoding of `size` bytes with the read factor `read_factor`.
constexpr double EncodingCost(uint64_t size, double read_factor = 1.0) {
    return static_cast<double>(size) * read_factor;
}

/// A string value: a plain aggregate rather than std::string_view, so the per-value loops read
/// its fields without a call.
struct Bytes {
    const char* data;
    uint32_t size;
};

bool operator==(const Bytes& a, const Bytes& b) {
    return a.size == b.size && (a.size == 0 || std::memcmp(a.data, b.data, a.size) == 0);
}

/// The values of a string array stored back to back, as the column writer buffers them, so a
/// Trivial encoding can take them without copying.
struct StringBlob {
    std::string_view data;
    const uint32_t* lengths;
};

/// What the encoding of a string array is chosen by, taken in one pass over it.
struct StringSummary {
    /// Runs of equal adjacent values.
    uint32_t runs = 0;
    uint64_t total_bytes = 0;
    uint32_t min_length = 0;
    uint32_t max_length = 0;
};

/// Three-way comparison of byte strings, ordered like std::string_view.
int32_t CompareBytes(const char* a, uint32_t a_size, const char* b, uint32_t b_size) {
    const uint32_t common = a_size < b_size ? a_size : b_size;
    if (common > 0) {
        const int32_t result = std::memcmp(a, b, common);
        if (result != 0) {
            return result;
        }
    }
    return a_size < b_size ? -1 : (a_size > b_size ? 1 : 0);
}

uint64_t PackedSize(uint64_t count, int32_t bits) {
    return (count * static_cast<uint64_t>(bits) + 7) / 8 + kBitPackSlop;
}

/// The encoding type, data type and row count that start every encoding.
constexpr size_t kEncodingPrefixSize = 2 + sizeof(uint32_t);

void AppendPrefix(std::string* out, EncodingType encoding, DataType data_type, uint32_t rows) {
    out->push_back(static_cast<char>(encoding));
    out->push_back(static_cast<char>(data_type));
    AppendValue<uint32_t>(out, rows);
}

/// Bit-packs `values[i] - baseline`, each `bits` (1 to 64) bits wide, little-endian into `out`,
/// which must hold PackedSize(count, bits) zeroed bytes. Whole 64-bit words are stored as they
/// fill.
template <typename T>
void PackBits(const T* values, uint32_t count, T baseline, int32_t bits, char* out) {
    const uint64_t mask = bits >= 64 ? ~0ULL : ((1ULL << bits) - 1);
    uint64_t word = 0;
    int32_t filled = 0;
    for (uint32_t i = 0; i < count; ++i) {
        const uint64_t delta = static_cast<uint64_t>(static_cast<T>(values[i] - baseline)) & mask;
        word |= delta << filled;
        filled += bits;
        if (filled >= 64) {
            std::memcpy(out, &word, sizeof(word));
            out += sizeof(word);
            filled -= 64;
            // The high bits of `delta` that did not fit start the next word.
            word = filled > 0 ? delta >> (bits - filled) : 0;
        }
    }
    if (filled > 0) {
        std::memcpy(out, &word, static_cast<size_t>((filled + 7) / 8));
    }
}

/// Order statistics of an integer array, computed with the signedness of its data type.
template <typename T>
struct IntegerRange {
    T min = 0;
    /// max - min, as an unsigned difference.
    uint64_t span = 0;
};

/// The bytes of the varints of `values` minus `baseline`, the payload of a Varint encoding.
template <typename T>
uint64_t VarintPayloadSize(const T* values, uint32_t count, T baseline) {
    uint64_t bytes = 0;
    for (uint32_t i = 0; i < count; ++i) {
        const auto delta = static_cast<uint64_t>(static_cast<T>(values[i] - baseline));
        bytes += std::max<uint64_t>(1, (std::bit_width(delta) + 6) / 7);
    }
    return bytes;
}

template <typename T>
IntegerRange<T> ComputeRange(DataType data_type, const T* values, uint32_t count) {
    IntegerRange<T> range;
    if (count == 0) {
        return range;
    }
    if (IsSignedDataType(data_type)) {
        using S = std::make_signed_t<T>;
        // Conversions between the signed and unsigned type keep the bits (C++20).
        S min = static_cast<S>(values[0]);
        S max = min;
        for (uint32_t i = 1; i < count; ++i) {
            const auto value = static_cast<S>(values[i]);
            if (value < min) {
                min = value;
            }
            if (value > max) {
                max = value;
            }
        }
        range.min = static_cast<T>(min);
        range.span = static_cast<uint64_t>(static_cast<T>(static_cast<T>(max) - range.min));
    } else {
        T min = values[0];
        T max = values[0];
        for (uint32_t i = 1; i < count; ++i) {
            const T value = values[i];
            if (value < min) {
                min = value;
            }
            if (value > max) {
                max = value;
            }
        }
        range.min = min;
        range.span = static_cast<uint64_t>(static_cast<T>(max - min));
    }
    return range;
}

/// The distinct values of an array in first-occurrence order, with the count of each and the
/// index among them of every row's value.
template <typename T>
struct Distinct {
    std::vector<T> values;
    std::vector<uint32_t> counts;
    std::vector<uint32_t> indices;

    size_t size() const {
        return values.size();
    }
};

/// The most distinct values a dictionary or mainly-constant candidate is considered with.
size_t DistinctLimit(uint32_t count) {
    return std::min<size_t>(kMaxDistinctValues, std::max<uint32_t>(count / 2, 1));
}

/// The distinct values of `values`, or nullopt when there are more than kMaxDistinctValues of
/// them or more than half of the values are distinct. One pass over a linear-probing table both
/// counts the values and assigns the dictionary index of every row.
///
/// Everything is held in plain arrays sized up front and the hash is computed in the loop, so a
/// value costs no calls in unoptimized builds, where growing vectors a value at a time and calling
/// out to hash would dominate. A rejected array, the usual outcome at high cardinality, then costs
/// little more than hashing the values up to the limit.
template <typename T>
std::optional<Distinct<T>> FindDistinct(const T* values, uint32_t count) {
    constexpr uint64_t kMultiplier = 0x9e3779b97f4a7c15ULL;
    const size_t limit = DistinctLimit(count);
    // Slots hold a distinct value's index plus one, 0 for an empty slot. Sized for `limit` values
    // at most half full, the table never grows.
    size_t capacity = 64;
    while (capacity < limit * 2) {
        capacity *= 2;
    }
    const size_t mask = capacity - 1;
    std::unique_ptr<uint32_t[]> slots(new uint32_t[capacity]);
    std::memset(slots.get(), 0, capacity * sizeof(uint32_t));
    // Written before they are read, so left uninitialized.
    std::unique_ptr<T[]> distinct_values(new T[limit]);
    // The hash of every distinct value, compared before the value.
    std::unique_ptr<uint64_t[]> distinct_hashes(new uint64_t[limit]);
    std::unique_ptr<uint32_t[]> distinct_counts(new uint32_t[limit]);
    std::unique_ptr<uint32_t[]> indices(new uint32_t[count]);
    uint32_t* slot_data = slots.get();
    T* value_data = distinct_values.get();
    uint64_t* hash_data = distinct_hashes.get();
    uint32_t* count_data = distinct_counts.get();
    uint32_t* row_indices = indices.get();
    uint32_t distinct_count = 0;
    for (uint32_t i = 0; i < count; ++i) {
        const T value = values[i];
        // The hash only places values in the table: the dictionary keeps the order of first
        // occurrence. Strings are mixed in a word at a time; both are finalized like
        // MurmurHash3's fmix64.
        uint64_t hash;
        if constexpr (std::is_same_v<T, Bytes>) {
            const char* data = value.data;
            size_t size = value.size;
            hash = kMultiplier ^ size;
            while (size >= sizeof(uint64_t)) {
                uint64_t word;
                std::memcpy(&word, data, sizeof(word));
                hash = (hash ^ word) * kMultiplier;
                hash ^= hash >> 29;
                data += sizeof(word);
                size -= sizeof(word);
            }
            if (size > 0) {
                uint64_t word = 0;
                std::memcpy(&word, data, size);
                hash = (hash ^ word) * kMultiplier;
                hash ^= hash >> 29;
            }
        } else {
            static_assert(std::is_unsigned_v<T>);
            hash = static_cast<uint64_t>(value);
        }
        hash ^= hash >> 33;
        hash *= 0xff51afd7ed558ccdULL;
        hash ^= hash >> 33;
        hash *= 0xc4ceb9fe1a85ec53ULL;
        hash ^= hash >> 33;
        size_t pos = static_cast<size_t>(hash) & mask;
        uint32_t index;
        while (true) {
            const uint32_t slot = slot_data[pos];
            if (slot == 0) {
                if (distinct_count >= limit) {
                    return std::nullopt;
                }
                index = distinct_count++;
                value_data[index] = value;
                hash_data[index] = hash;
                count_data[index] = 0;
                slot_data[pos] = index + 1;
                break;
            }
            if (hash_data[slot - 1] == hash && value_data[slot - 1] == value) {
                index = slot - 1;
                break;
            }
            pos = (pos + 1) & mask;
        }
        ++count_data[index];
        row_indices[i] = index;
    }
    Distinct<T> distinct;
    distinct.values.assign(value_data, value_data + distinct_count);
    distinct.counts.assign(count_data, count_data + distinct_count);
    distinct.indices.assign(row_indices, row_indices + count);
    return distinct;
}

/// String arrays with fewer values are searched for a dictionary in full: sampling them first
/// would save little.
constexpr uint32_t kMinSampledStringCount = 4096;

/// Rows of a string array sampled to tell, before searching it for a dictionary, that its values
/// are nearly all distinct, as a column of keys or identifiers is: the search would hash up to
/// half of them only to find more distinct values than a dictionary is considered with.
///
/// The rows are taken in ascending order, so the encoder can take them in its pass over the
/// values, separated by pseudo-random gaps of 1 to 2 * mean_gap - 1 rows. A fixed sequence keeps
/// the encoding a function of the values alone, and gaps that vary, unlike a fixed stride, still
/// catch values repeated next to each other or at a regular distance.
struct StringSampler {
    /// The longest gap, 0 when the array is not sampled.
    uint32_t max_gap = 0;
    /// The most rows taken.
    uint32_t capacity = 0;
};

StringSampler MakeStringSampler(uint32_t count) {
    StringSampler sampler;
    if (count < kMinSampledStringCount) {
        return sampler;
    }
    // About sqrt(100 * count) rows, a little over what SampleRulesOutDictionary() requires.
    const auto size = static_cast<uint32_t>(std::sqrt(100.0 * static_cast<double>(count))) + 1;
    sampler.max_gap = 2 * (count / size) - 1;
    sampler.capacity = 2 * size;
    return sampler;
}

/// The rows from sampled row `index - 1` to sampled row `index`; sampled row 0 is row
/// SampleGap(sampler, 0) - 1.
uint64_t SampleGap(const StringSampler& sampler, uint32_t index) {
    // MurmurHash3's fmix64 of the index.
    uint64_t hash = static_cast<uint64_t>(index) + 0x9e3779b97f4a7c15ULL;
    hash ^= hash >> 33;
    hash *= 0xff51afd7ed558ccdULL;
    hash ^= hash >> 33;
    hash *= 0xc4ceb9fe1a85ec53ULL;
    hash ^= hash >> 33;
    return 1 + hash % sampler.max_gap;
}

/// Whether the `size` rows a StringSampler took from an array of `count` values show it to have
/// more distinct values than a dictionary is considered with: none of them repeats, and they are
/// enough that one would almost surely repeat otherwise.
///
/// With at most half of the values distinct, at least count / 2 pairs of rows hold equal values.
/// A row is sampled with probability about 1 / mean_gap = size / count, and the row any distance
/// after a sampled one with probability at least about 1 / (2 * mean_gap), so each such pair is
/// sampled with probability at least about (size / count)^2 / 2, and at least
/// size^2 / (4 * count) of them are expected among the sample: 20 or more when size^2 is at least
/// 80 * count, which leaves about e^-20 for the chance that none is. The search is skipped only
/// then; otherwise it runs as it always did.
bool SampleRulesOutDictionary(const Bytes* sample, uint32_t size, uint32_t count) {
    if (size < 2 || static_cast<uint64_t>(size) * size < 80 * static_cast<uint64_t>(count)) {
        return false;
    }
    // A linear-probing table of sample indices plus one, at most half full, which stops at the
    // first repeat: a sample of an array with few distinct values repeats within a few rows.
    size_t capacity = 64;
    while (capacity < static_cast<size_t>(size) * 2) {
        capacity *= 2;
    }
    const size_t mask = capacity - 1;
    std::vector<uint32_t> slots(capacity, 0);
    uint32_t* slot_data = slots.data();
    const std::hash<std::string_view> hasher;
    for (uint32_t i = 0; i < size; ++i) {
        const Bytes& value = sample[i];
        size_t pos = hasher(std::string_view(value.data, value.size)) & mask;
        while (slot_data[pos] != 0) {
            if (sample[slot_data[pos] - 1] == value) {
                return false;
            }
            pos = (pos + 1) & mask;
        }
        slot_data[pos] = i + 1;
    }
    return true;
}

/// SampleRulesOutDictionary() for `values`, sampled as a StringSampler takes them.
bool StringsRuleOutDictionary(const Bytes* values, uint32_t count) {
    const StringSampler sampler = MakeStringSampler(count);
    if (sampler.max_gap == 0) {
        return false;
    }
    std::unique_ptr<Bytes[]> sample(new Bytes[sampler.capacity]);
    uint32_t size = 0;
    uint64_t row = SampleGap(sampler, 0) - 1;
    while (row < count && size < sampler.capacity) {
        sample[size++] = values[row];
        row += SampleGap(sampler, size);
    }
    return SampleRulesOutDictionary(sample.get(), size, count);
}

/// FindDistinct() for integers from `min` to `min + range_size - 1`, counted in an array of
/// `range_size` slots: the same values, counts and indices without hashing.
template <typename T>
std::optional<Distinct<T>> FindDistinctInRange(const T* values, uint32_t count, T min,
                                               uint32_t range_size) {
    const size_t limit = DistinctLimit(count);
    Distinct<T> distinct;
    distinct.indices.resize(count);
    // A distinct value's index plus one, 0 for a value not seen yet.
    std::vector<uint32_t> slots(range_size, 0);
    uint32_t* slot_data = slots.data();
    uint32_t* row_indices = distinct.indices.data();
    uint32_t* counts = nullptr;
    uint32_t distinct_count = 0;
    for (uint32_t i = 0; i < count; ++i) {
        const T value = values[i];
        uint32_t& slot = slot_data[static_cast<T>(value - min)];
        if (slot == 0) {
            if (distinct_count >= limit) {
                return std::nullopt;
            }
            distinct.values.push_back(value);
            distinct.counts.push_back(0);
            counts = distinct.counts.data();
            slot = ++distinct_count;
        }
        ++counts[slot - 1];
        row_indices[i] = slot - 1;
    }
    return distinct;
}

template <typename T>
uint32_t CountRuns(const T* values, uint32_t count) {
    if (count == 0) {
        return 0;
    }
    uint32_t runs = 1;
    for (uint32_t i = 1; i < count; ++i) {
        if (!(values[i] == values[i - 1])) {
            ++runs;
        }
    }
    return runs;
}

/// The number of runs of equal bits among the first `count` bits of `bitmap`, counted 64 bits
/// at a time: a run starts at every bit that differs from the one before it.
uint32_t CountBitRuns(const uint8_t* bitmap, uint32_t count) {
    if (count == 0) {
        return 0;
    }
    uint64_t changes = 0;
    // Bit 0 is compared with itself: the first run is the one added at the end.
    uint64_t previous = bitmap[0] & 1;
    for (uint64_t pos = 0; pos < count; pos += 64) {
        const uint64_t bits = std::min<uint64_t>(64, count - pos);
        uint64_t word = 0;
        std::memcpy(&word, bitmap + pos / 8, static_cast<size_t>((bits + 7) / 8));
        uint64_t differs = word ^ ((word << 1) | previous);
        if (bits < 64) {
            differs &= (1ULL << bits) - 1;
        }
        changes += static_cast<uint64_t>(std::popcount(differs));
        previous = (word >> (bits - 1)) & 1;
    }
    return static_cast<uint32_t>(changes + 1);
}

class EncoderImpl {
 public:
    explicit EncoderImpl(const CompressionOptions& compression) : compression_(compression) {}

    /// `known_range`, when given for an integer `data_type`, is the range of `values`, which is
    /// then not computed again.
    template <typename T>
    Result<std::string> Numeric(DataType data_type, const T* values, uint32_t count, int32_t depth,
                                const IntegerRange<T>* known_range = nullptr) const {
        static_assert(std::is_unsigned_v<T>);
        if (count == 0) {
            return Trivial(data_type, values, count);
        }
        const bool integer = IsIntegerDataType(data_type);
        IntegerRange<T> range;
        if (integer) {
            range = known_range != nullptr ? *known_range : ComputeRange(data_type, values, count);
        }
        // Past the cascade the runs only tell whether the array is constant, which for integers
        // is whether it spans one value: nested arrays such as string lengths or dictionary
        // indices then skip a pass over their values.
        uint32_t runs = 0;
        if (integer && depth >= kMaxCascadeDepth) {
            if (range.span == 0) {
                return Constant(data_type, values[0], count);
            }
        } else {
            runs = CountRuns(values, count);
            if (runs == 1) {
                return Constant(data_type, values[0], count);
            }
        }
        // The format stores nested floating point values with their logical type and nested
        // integers with the unsigned type of the same width.
        const DataType nested_type =
            IsFloatingDataType(data_type) ? data_type : PhysicalDataType(data_type);
        constexpr uint64_t width = sizeof(T);

        enum class Choice { kTrivial, kFixedBitWidth, kVarint, kRle, kDictionary, kMainlyConstant };
        Choice choice = Choice::kTrivial;
        double best = EncodingCost(7 + count * width, kTrivialReadFactor);
        auto bits = static_cast<int32_t>(width * 8);
        if (integer) {
            bits = BitsRequired(range.span);
            const double fbw =
                EncodingCost(8 + width + PackedSize(count, bits), kFixedBitWidthReadFactor);
            if (fbw < best) {
                best = fbw;
                choice = Choice::kFixedBitWidth;
            }
        }
        std::optional<Distinct<T>> distinct;
        uint64_t varint_bytes = 0;
        if (depth < kMaxCascadeDepth) {
            // Like the reference writer, 4 and 8 byte integers may be stored as varints. Every
            // varint takes a byte at least, so the values are only measured when Varint may win.
            if constexpr (width == 4 || width == 8) {
                if (integer && EncodingCost(kEncodingPrefixSize + width + count) < best) {
                    varint_bytes = VarintPayloadSize(values, count, range.min);
                    const double varint = EncodingCost(kEncodingPrefixSize + width + varint_bytes);
                    if (varint < best) {
                        best = varint;
                        choice = Choice::kVarint;
                    }
                }
            }
            if (runs <= count / 4) {
                const double rle = EncodingCost(10 + NestedEstimate(runs, BitsRequired(count), 4) +
                                                NestedEstimate(runs, bits, width));
                if (rle < best) {
                    best = rle;
                    choice = Choice::kRle;
                }
            }
            if (integer && range.span < std::min<uint64_t>(kMaxDenseRangeSize, count)) {
                distinct = FindDistinctInRange(values, count, range.min,
                                               static_cast<uint32_t>(range.span + 1));
            } else {
                distinct = FindDistinct(values, count);
            }
            if (distinct && distinct->size() > 1) {
                const auto d = static_cast<uint32_t>(distinct->size());
                const double dictionary =
                    EncodingCost(10 + NestedEstimate(d, bits, width) +
                                 NestedEstimate(count, BitsRequired(d - 1), 4));
                if (dictionary < best) {
                    best = dictionary;
                    choice = Choice::kDictionary;
                }
                uint32_t common = 0;
                for (uint32_t entry_count : distinct->counts) {
                    common = std::max(common, entry_count);
                }
                const uint32_t others = count - common;
                const double mainly_constant =
                    EncodingCost(14 + width + SparseBoolEstimate(count, others) +
                                 NestedEstimate(others, bits, width));
                if (mainly_constant < best) {
                    best = mainly_constant;
                    choice = Choice::kMainlyConstant;
                }
            }
        }
        switch (choice) {
            case Choice::kFixedBitWidth:
                return FixedBitWidth(data_type, values, count, range.min, bits);
            case Choice::kVarint:
                return Varint(data_type, values, count, range.min, varint_bytes);
            case Choice::kRle:
                return Rle(data_type, nested_type, values, count, depth);
            case Choice::kDictionary:
                return Dictionary(data_type, nested_type, count, *distinct, depth);
            case Choice::kMainlyConstant:
                return MainlyConstant(data_type, nested_type, values, count, *distinct, depth);
            case Choice::kTrivial:
            default:
                return Trivial(data_type, values, count);
        }
    }

    Result<std::string> Bool(const uint8_t* values, uint32_t count, int32_t depth) const {
        std::vector<uint8_t> bitmap((static_cast<size_t>(count) + 7) / 8);
        PackBools(values, count, bitmap.data());
        return BoolBitmap(bitmap.data(), count, depth);
    }

    /// Encodes the first `count` bits of `bitmap`. The counts that choose the encoding are taken
    /// a word at a time, and the runs are only walked when RLE or SparseBool may win.
    Result<std::string> BoolBitmap(const uint8_t* bitmap, uint32_t count, int32_t depth) const {
        const uint32_t trues =
            count == 0 ? 0 : static_cast<uint32_t>(arrow::internal::CountSetBits(bitmap, 0, count));
        if (count > 0 && (trues == 0 || trues == count)) {
            std::string out;
            AppendPrefix(&out, EncodingType::kConstant, DataType::kBool, count);
            out.push_back(static_cast<char>(trues == count ? 1 : 0));
            return out;
        }
        enum class Choice { kTrivial, kSparse, kRle };
        Choice choice = Choice::kTrivial;
        double best = EncodingCost(7 + PackedSize(count, 1), kTrivialReadFactor);
        const uint32_t minority = std::min(trues, count - trues);
        const double sparse =
            EncodingCost(7 + NestedEstimate(minority + 1, BitsRequired(count), 4));
        if (count > 0 && sparse < best) {
            best = sparse;
            choice = Choice::kSparse;
        }
        if (depth < kMaxCascadeDepth && count > 0) {
            const uint32_t run_count = CountBitRuns(bitmap, count);
            // The longest run is at least as long as the average one, which bounds the estimate
            // from below: the runs are only walked for the longest when RLE may win.
            const uint32_t average_run = (count + run_count - 1) / run_count;
            if (EncodingCost(11 + NestedEstimate(run_count, BitsRequired(average_run), 4)) < best) {
                int64_t max_run = 0;
                arrow::internal::BitRunReader reader(bitmap, 0, count);
                for (arrow::internal::BitRun run = reader.NextRun(); run.length != 0;
                     run = reader.NextRun()) {
                    if (run.length > max_run) {
                        max_run = run.length;
                    }
                }
                const double rle = EncodingCost(
                    11 +
                    NestedEstimate(run_count, BitsRequired(static_cast<uint64_t>(max_run)), 4));
                if (rle < best) {
                    choice = Choice::kRle;
                }
            }
        }
        switch (choice) {
            case Choice::kSparse: {
                // Like the reference writer, the sparse value is the minority one and the row
                // count terminates the index list.
                const bool sparse_value = trues <= count / 2;
                std::vector<uint32_t> indices;
                indices.reserve(minority + 1);
                uint32_t row = 0;
                arrow::internal::BitRunReader reader(bitmap, 0, count);
                for (arrow::internal::BitRun run = reader.NextRun(); run.length != 0;
                     run = reader.NextRun()) {
                    const auto length = static_cast<uint32_t>(run.length);
                    if (run.set == sparse_value) {
                        for (uint32_t i = 0; i < length; ++i) {
                            indices.push_back(row + i);
                        }
                    }
                    row += length;
                }
                indices.push_back(count);
                PAIMON_ASSIGN_OR_RAISE(
                    std::string encoded_indices,
                    Numeric<uint32_t>(DataType::kUint32, indices.data(),
                                      static_cast<uint32_t>(indices.size()), depth + 1));
                std::string out;
                AppendPrefix(&out, EncodingType::kSparseBool, DataType::kBool, count);
                out.push_back(static_cast<char>(sparse_value ? 1 : 0));
                out.append(encoded_indices);
                return out;
            }
            case Choice::kRle: {
                std::vector<uint32_t> runs;
                arrow::internal::BitRunReader reader(bitmap, 0, count);
                for (arrow::internal::BitRun run = reader.NextRun(); run.length != 0;
                     run = reader.NextRun()) {
                    runs.push_back(static_cast<uint32_t>(run.length));
                }
                PAIMON_ASSIGN_OR_RAISE(
                    std::string encoded_runs,
                    Numeric<uint32_t>(DataType::kUint32, runs.data(),
                                      static_cast<uint32_t>(runs.size()), depth + 1));
                std::string out;
                AppendPrefix(&out, EncodingType::kRle, DataType::kBool, count);
                PAIMON_RETURN_NOT_OK(AppendLengthPrefixed(&out, encoded_runs));
                out.push_back(static_cast<char>(bitmap[0] & 1));
                return out;
            }
            case Choice::kTrivial:
            default: {
                // The bitmap as it is, with the bits past `count` cleared and the slop zeroed.
                std::string packed(static_cast<size_t>(PackedSize(count, 1)), '\0');
                const size_t bytes = (static_cast<size_t>(count) + 7) / 8;
                if (bytes > 0) {
                    std::memcpy(packed.data(), bitmap, bytes);
                    if (count % 8 != 0) {
                        packed[bytes - 1] =
                            static_cast<char>(bitmap[bytes - 1] & ((1u << (count % 8)) - 1));
                    }
                }
                std::string out;
                AppendPrefix(&out, EncodingType::kTrivial, DataType::kBool, count);
                PAIMON_RETURN_NOT_OK(AppendCompressible(&out, packed));
                return out;
            }
        }
    }

    /// `blob`, when given, holds `values` back to back, for a Trivial encoding to use as it is.
    Result<std::string> String(const Bytes* values, uint32_t count, int32_t depth,
                               const StringBlob* blob = nullptr) const {
        // One pass for the runs, the total size and the shortest and longest value.
        StringSummary summary;
        summary.runs = count > 0 ? 1 : 0;
        summary.min_length = count > 0 ? values[0].size : 0;
        for (uint32_t i = 0; i < count; ++i) {
            const uint32_t size = values[i].size;
            summary.total_bytes += size;
            if (size < summary.min_length) {
                summary.min_length = size;
            }
            if (size > summary.max_length) {
                summary.max_length = size;
            }
            if (i > 0 && !(values[i] == values[i - 1])) {
                ++summary.runs;
            }
        }
        return String(values, count, summary, depth, blob);
    }

    /// String() with the summary of `values` already taken.
    Result<std::string> String(const Bytes* values, uint32_t count, const StringSummary& summary,
                               int32_t depth, const StringBlob* blob) const {
        const uint32_t runs = summary.runs;
        const uint64_t total_bytes = summary.total_bytes;
        const uint32_t max_length = summary.max_length;
        if (runs == 1) {
            return ConstantString(std::string_view(values[0].data, values[0].size), count);
        }
        enum class Choice { kTrivial, kRle, kDictionary };
        Choice choice = Choice::kTrivial;
        double best =
            EncodingCost(11 + NestedEstimate(count, BitsRequired(max_length), 4) + total_bytes,
                         kTrivialReadFactor);
        std::optional<Distinct<Bytes>> distinct;
        if (depth < kMaxCascadeDepth && count > 0) {
            if (runs <= count / 4) {
                uint64_t run_bytes = values[0].size;
                for (uint32_t i = 1; i < count; ++i) {
                    if (!(values[i] == values[i - 1])) {
                        run_bytes += values[i].size;
                    }
                }
                const double rle =
                    EncodingCost(10 + NestedEstimate(runs, BitsRequired(count), 4) + 11 +
                                 NestedEstimate(runs, BitsRequired(max_length), 4) + run_bytes);
                if (rle < best) {
                    best = rle;
                    choice = Choice::kRle;
                }
            }
            if (!StringsRuleOutDictionary(values, count)) {
                distinct = FindDistinct(values, count);
            }
            if (distinct) {
                const auto d = static_cast<uint32_t>(distinct->size());
                uint64_t alphabet_bytes = 0;
                for (const Bytes& value : distinct->values) {
                    alphabet_bytes += value.size;
                }
                const double dictionary =
                    EncodingCost(10 + 11 + NestedEstimate(d, BitsRequired(max_length), 4) +
                                 alphabet_bytes + NestedEstimate(count, BitsRequired(d - 1), 4));
                if (dictionary < best) {
                    choice = Choice::kDictionary;
                }
            }
        }
        switch (choice) {
            case Choice::kRle:
                return Rle(DataType::kString, DataType::kString, values, count, depth);
            case Choice::kDictionary:
                return Dictionary(DataType::kString, DataType::kString, count, *distinct, depth);
            case Choice::kTrivial:
            default:
                return TrivialString(values, count, summary, depth, blob);
        }
    }

    Result<std::string> ConstantString(std::string_view value, uint32_t count) const {
        std::string out;
        AppendPrefix(&out, EncodingType::kConstant, DataType::kString, count);
        PAIMON_RETURN_NOT_OK(AppendLengthPrefixed(&out, value));
        return out;
    }

    /// `values` is only read when `blob` is not given. The lengths are encoded with the range
    /// `summary` gives them.
    Result<std::string> TrivialString(const Bytes* values, uint32_t count,
                                      const StringSummary& summary, int32_t depth,
                                      const StringBlob* blob) const {
        std::vector<uint32_t> own_lengths;
        std::string own_data;
        const uint32_t* lengths = nullptr;
        std::string_view data;
        if (blob != nullptr) {
            lengths = blob->lengths;
            data = blob->data;
        } else {
            own_lengths.resize(count);
            own_data.reserve(static_cast<size_t>(summary.total_bytes));
            for (uint32_t i = 0; i < count; ++i) {
                own_lengths[i] = values[i].size;
                own_data.append(values[i].data, values[i].size);
            }
            lengths = own_lengths.data();
            data = own_data;
        }
        IntegerRange<uint32_t> length_range;
        length_range.min = summary.min_length;
        length_range.span = summary.max_length - summary.min_length;
        PAIMON_ASSIGN_OR_RAISE(
            std::string encoded_lengths,
            Numeric<uint32_t>(DataType::kUint32, lengths, count, depth + 1, &length_range));
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> compressed,
                               TryCompress(compression_, data));
        const std::string_view payload = compressed ? std::string_view(*compressed) : data;
        std::string out;
        out.reserve(kEncodingPrefixSize + 1 + sizeof(uint32_t) + encoded_lengths.size() +
                    payload.size());
        AppendPrefix(&out, EncodingType::kTrivial, DataType::kString, count);
        out.push_back(
            static_cast<char>(compressed ? compression_.type : CompressionType::kUncompressed));
        PAIMON_RETURN_NOT_OK(AppendLengthPrefixed(&out, encoded_lengths));
        out.append(payload.data(), payload.size());
        return out;
    }

    Status AppendCompressible(std::string* out, std::string_view payload) const {
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> compressed,
                               TryCompress(compression_, payload));
        if (compressed) {
            out->push_back(static_cast<char>(compression_.type));
            out->append(*compressed);
        } else {
            out->push_back(static_cast<char>(CompressionType::kUncompressed));
            out->append(payload.data(), payload.size());
        }
        return Status::OK();
    }

 private:
    /// Estimated size of a nested integer array, encoded with Trivial or FixedBitWidth, whichever
    /// costs less.
    static uint64_t NestedEstimate(uint32_t count, int32_t bits, uint64_t width) {
        const uint64_t trivial = 7 + count * width;
        const uint64_t fixed_bit_width = 8 + width + PackedSize(count, bits);
        return EncodingCost(fixed_bit_width, kFixedBitWidthReadFactor) <
                       EncodingCost(trivial, kTrivialReadFactor)
                   ? fixed_bit_width
                   : trivial;
    }

    /// Estimated size of a nested bool array, encoded with Trivial or SparseBool, whichever costs
    /// less.
    static uint64_t SparseBoolEstimate(uint32_t count, uint32_t minority) {
        const uint64_t trivial = 7 + PackedSize(count, 1);
        const uint64_t sparse = 7 + NestedEstimate(minority + 1, BitsRequired(count), 4);
        return EncodingCost(sparse) < EncodingCost(trivial, kTrivialReadFactor) ? sparse : trivial;
    }

    template <typename T>
    Result<std::string> Trivial(DataType data_type, const T* values, uint32_t count) const {
        std::string out;
        AppendPrefix(&out, EncodingType::kTrivial, data_type, count);
        PAIMON_RETURN_NOT_OK(
            AppendCompressible(&out, std::string_view(reinterpret_cast<const char*>(values),
                                                      static_cast<size_t>(count) * sizeof(T))));
        return out;
    }

    template <typename T>
    Result<std::string> Constant(DataType data_type, T value, uint32_t count) const {
        std::string out;
        AppendPrefix(&out, EncodingType::kConstant, data_type, count);
        AppendValue<T>(&out, value);
        return out;
    }

    template <typename T>
    Result<std::string> FixedBitWidth(DataType data_type, const T* values, uint32_t count,
                                      T baseline, int32_t bits) const {
        std::string packed(static_cast<size_t>(PackedSize(count, bits)), '\0');
        if (bits > 0) {
            PackBits(values, count, baseline, bits, packed.data());
        }
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> compressed,
                               TryCompress(compression_, packed));
        std::string out;
        AppendPrefix(&out, EncodingType::kFixedBitWidth, data_type, count);
        out.push_back(
            static_cast<char>(compressed ? compression_.type : CompressionType::kUncompressed));
        AppendValue<T>(&out, baseline);
        out.push_back(static_cast<char>(bits));
        out.append(compressed ? *compressed : packed);
        return out;
    }

    template <typename V>
    Result<std::string> EncodeNested(DataType data_type, const std::vector<V>& values,
                                     int32_t depth) const {
        const auto count = static_cast<uint32_t>(values.size());
        if constexpr (std::is_same_v<V, Bytes>) {
            return String(values.data(), count, depth);
        } else {
            return Numeric<V>(data_type, values.data(), count, depth);
        }
    }

    template <typename V>
    Result<std::string> Rle(DataType data_type, DataType nested_type, const V* values,
                            uint32_t count, int32_t depth) const {
        std::vector<uint32_t> run_lengths;
        std::vector<V> run_values;
        uint32_t run = 1;
        for (uint32_t i = 1; i < count; ++i) {
            if (values[i] == values[i - 1]) {
                ++run;
            } else {
                run_lengths.push_back(run);
                run_values.push_back(values[i - 1]);
                run = 1;
            }
        }
        run_lengths.push_back(run);
        run_values.push_back(values[count - 1]);
        PAIMON_ASSIGN_OR_RAISE(std::string encoded_runs,
                               EncodeNested<uint32_t>(DataType::kUint32, run_lengths, depth + 1));
        PAIMON_ASSIGN_OR_RAISE(std::string encoded_values,
                               EncodeNested<V>(nested_type, run_values, depth + 1));
        std::string out;
        AppendPrefix(&out, EncodingType::kRle, data_type, count);
        PAIMON_RETURN_NOT_OK(AppendLengthPrefixed(&out, encoded_runs));
        out.append(encoded_values);
        return out;
    }

    template <typename V>
    Result<std::string> Dictionary(DataType data_type, DataType nested_type, uint32_t count,
                                   const Distinct<V>& distinct, int32_t depth) const {
        const std::vector<V>& alphabet = distinct.values;
        const std::vector<uint32_t>& indices = distinct.indices;
        PAIMON_ASSIGN_OR_RAISE(std::string encoded_alphabet,
                               EncodeNested<V>(nested_type, alphabet, depth + 1));
        PAIMON_ASSIGN_OR_RAISE(std::string encoded_indices,
                               EncodeNested<uint32_t>(DataType::kUint32, indices, depth + 1));
        std::string out;
        AppendPrefix(&out, EncodingType::kDictionary, data_type, count);
        PAIMON_RETURN_NOT_OK(AppendLengthPrefixed(&out, encoded_alphabet));
        out.append(encoded_indices);
        return out;
    }

    /// Varints of the values minus `baseline`, the minimum, after it, like the reference writer.
    template <typename T>
    Result<std::string> Varint(DataType data_type, const T* values, uint32_t count, T baseline,
                               uint64_t payload_size) const {
        std::string out;
        out.reserve(kEncodingPrefixSize + sizeof(T) + payload_size);
        AppendPrefix(&out, EncodingType::kVarint, data_type, count);
        AppendValue<T>(&out, baseline);
        for (uint32_t i = 0; i < count; ++i) {
            AppendVarint(&out, static_cast<uint64_t>(static_cast<T>(values[i] - baseline)));
        }
        return out;
    }

    template <typename T>
    Result<std::string> MainlyConstant(DataType data_type, DataType nested_type, const T* values,
                                       uint32_t count, const Distinct<T>& distinct,
                                       int32_t depth) const {
        // The most frequent value, the first of them on a tie.
        uint32_t common_index = 0;
        for (uint32_t entry = 1; entry < distinct.counts.size(); ++entry) {
            if (distinct.counts[entry] > distinct.counts[common_index]) {
                common_index = entry;
            }
        }
        const T common = distinct.values[common_index];
        const uint32_t common_count = distinct.counts[common_index];
        std::vector<uint8_t> is_common((static_cast<size_t>(count) + 7) / 8, 0);
        std::vector<T> others;
        others.reserve(count - common_count);
        const uint32_t* indices = distinct.indices.data();
        for (uint32_t i = 0; i < count; ++i) {
            if (indices[i] == common_index) {
                is_common[i >> 3] = static_cast<uint8_t>(is_common[i >> 3] | (1u << (i & 7)));
            } else {
                others.push_back(values[i]);
            }
        }
        PAIMON_ASSIGN_OR_RAISE(std::string encoded_is_common,
                               BoolBitmap(is_common.data(), count, depth + 1));
        PAIMON_ASSIGN_OR_RAISE(std::string encoded_others,
                               EncodeNested<T>(nested_type, others, depth + 1));
        std::string out;
        AppendPrefix(&out, EncodingType::kMainlyConstant, data_type, count);
        PAIMON_RETURN_NOT_OK(AppendLengthPrefixed(&out, encoded_is_common));
        PAIMON_RETURN_NOT_OK(AppendLengthPrefixed(&out, encoded_others));
        AppendValue<T>(&out, common);
        return out;
    }

    const CompressionOptions& compression_;
};

}  // namespace

template <typename T>
Result<std::string> Encoder::EncodeNumeric(DataType data_type, const T* values,
                                           uint32_t count) const {
    if (DataTypeWidth(data_type) != sizeof(T) || data_type == DataType::kBool) {
        return Status::Invalid("Nimble data type ", static_cast<int32_t>(data_type),
                               " does not match a value width of ", sizeof(T));
    }
    return EncoderImpl(compression_).Numeric<T>(data_type, values, count, /*depth=*/0);
}

Result<std::string> Encoder::EncodeBool(const uint8_t* values, uint32_t count) const {
    return EncoderImpl(compression_).Bool(values, count, /*depth=*/0);
}

Result<std::string> Encoder::EncodeBoolBitmap(const uint8_t* bitmap, uint32_t count) const {
    return EncoderImpl(compression_).BoolBitmap(bitmap, count, /*depth=*/0);
}

Result<std::string> Encoder::EncodeString(const std::string_view* values, uint32_t count) const {
    std::vector<Bytes> bytes(count);
    for (uint32_t i = 0; i < count; ++i) {
        if (values[i].size() > std::numeric_limits<uint32_t>::max()) {
            return Status::Invalid("Nimble string value exceeds 4 GiB");
        }
        bytes[i] = Bytes{values[i].data(), static_cast<uint32_t>(values[i].size())};
    }
    return EncoderImpl(compression_).String(bytes.data(), count, /*depth=*/0);
}

namespace {

Status StringLengthsMismatch(const uint32_t* lengths, uint32_t count, size_t data_size) {
    uint64_t total = 0;
    for (uint32_t i = 0; i < count; ++i) {
        total += lengths[i];
    }
    return Status::Invalid("Nimble string lengths sum to ", total, " bytes, but ", data_size,
                           " bytes are given");
}

}  // namespace

Result<std::string> Encoder::EncodeStringBlob(std::string_view data, const uint32_t* lengths,
                                              uint32_t count, StringBounds* bounds) const {
    // One pass checks the lengths against the data, finds the bounds and summarizes the values for
    // choosing the encoding, comparing each value with the one before it. That order often
    // decides the bounds without another comparison, and when every value is above the one
    // before it, or every one below, as the keys of a sorted file are, no value repeats. The pass
    // also takes the rows StringsRuleOutDictionary() samples, so that values sampled without a
    // repeat are encoded without building the views String() takes.
    const char* begin = data.data();
    const uint64_t size = data.size();
    StringSummary summary;
    summary.total_bytes = size;
    bool ascending = true;
    bool descending = true;
    const StringSampler sampler = MakeStringSampler(count);
    std::unique_ptr<Bytes[]> sample;
    uint32_t sampled = 0;
    // The next row to sample, past every row once none is left to sample.
    uint64_t next_sample = std::numeric_limits<uint64_t>::max();
    if (sampler.max_gap > 0) {
        sample = std::make_unique<Bytes[]>(sampler.capacity);
        next_sample = SampleGap(sampler, 0) - 1;
    }
    // Called only for the sampled rows.
    auto take_sample = [&](const char* value, uint32_t value_size) {
        sample[sampled++] = Bytes{value, value_size};
        next_sample = sampled < sampler.capacity ? next_sample + SampleGap(sampler, sampled)
                                                 : std::numeric_limits<uint64_t>::max();
    };
    uint64_t pos = 0;
    if (count > 0) {
        uint32_t previous_size = lengths[0];
        if (previous_size > size) {
            return StringLengthsMismatch(lengths, count, data.size());
        }
        const char* previous = begin;
        pos = previous_size;
        if (next_sample == 0) {
            take_sample(previous, previous_size);
        }
        const char* min = previous;
        uint32_t min_size = previous_size;
        uint32_t min_index = 0;
        const char* max = previous;
        uint32_t max_size = previous_size;
        uint32_t max_index = 0;
        uint32_t runs = 1;
        uint32_t min_length = previous_size;
        uint32_t max_length = previous_size;
        for (uint32_t i = 1; i < count; ++i) {
            const uint32_t value_size = lengths[i];
            if (value_size > size - pos) {
                return StringLengthsMismatch(lengths, count, data.size());
            }
            const char* value = begin + pos;
            pos += value_size;
            if (i == next_sample) {
                take_sample(value, value_size);
            }
            if (value_size < min_length) {
                min_length = value_size;
            } else if (value_size > max_length) {
                max_length = value_size;
            }
            // CompareBytes(value, previous), without the call.
            const uint32_t common = value_size < previous_size ? value_size : previous_size;
            int32_t order = common > 0 ? std::memcmp(value, previous, common) : 0;
            if (order == 0) {
                order = value_size < previous_size ? -1 : (value_size > previous_size ? 1 : 0);
            }
            if (order > 0) {
                ++runs;
                descending = false;
                // Above the previous value, so not below the minimum, and above the maximum
                // when the previous value is it.
                if (max_index == i - 1 || CompareBytes(max, max_size, value, value_size) < 0) {
                    max = value;
                    max_size = value_size;
                    max_index = i;
                }
            } else if (order < 0) {
                ++runs;
                ascending = false;
                if (min_index == i - 1 || CompareBytes(value, value_size, min, min_size) < 0) {
                    min = value;
                    min_size = value_size;
                    min_index = i;
                }
            } else {
                ascending = false;
                descending = false;
                // Equal to the previous value, so a bound when that is.
                if (min_index == i - 1) {
                    min_index = i;
                }
                if (max_index == i - 1) {
                    max_index = i;
                }
            }
            previous = value;
            previous_size = value_size;
        }
        summary.runs = runs;
        summary.min_length = min_length;
        summary.max_length = max_length;
        if (bounds != nullptr) {
            bounds->min = std::string_view(min, min_size);
            bounds->max = std::string_view(max, max_size);
        }
    }
    if (pos != size) {
        return StringLengthsMismatch(lengths, count, data.size());
    }
    const EncoderImpl impl(compression_);
    if (summary.runs == 1) {
        return impl.ConstantString(std::string_view(begin, lengths[0]), count);
    }
    const StringBlob blob{data, lengths};
    if (count > 1 && (ascending || descending)) {
        // Every value is distinct, which leaves no runs for RLE and more distinct values than a
        // dictionary is considered with: String() would choose Trivial after looking for them.
        return impl.TrivialString(/*values=*/nullptr, count, summary, /*depth=*/0, &blob);
    }
    if (summary.runs > count / 4 && SampleRulesOutDictionary(sample.get(), sampled, count)) {
        // Too many runs for RLE, and String() would take the same sample and skip the
        // dictionary: it would choose Trivial.
        return impl.TrivialString(/*values=*/nullptr, count, summary, /*depth=*/0, &blob);
    }
    // Written before they are read, so left uninitialized.
    std::unique_ptr<Bytes[]> bytes(new Bytes[count]);
    Bytes* out = bytes.get();
    pos = 0;
    for (uint32_t i = 0; i < count; ++i) {
        out[i].data = begin + pos;
        out[i].size = lengths[i];
        pos += lengths[i];
    }
    return impl.String(out, count, summary, /*depth=*/0, &blob);
}

namespace {

Result<std::string> WrapNullable(DataType data_type, std::string_view encoded_values,
                                 std::string_view encoded_nulls, uint32_t rows) {
    std::string out;
    out.reserve(kEncodingPrefixSize + sizeof(uint32_t) + encoded_values.size() +
                encoded_nulls.size());
    AppendPrefix(&out, EncodingType::kNullable, data_type, rows);
    PAIMON_RETURN_NOT_OK(AppendLengthPrefixed(&out, encoded_values));
    out.append(encoded_nulls.data(), encoded_nulls.size());
    return out;
}

}  // namespace

Result<std::string> Encoder::EncodeNullable(DataType data_type, std::string_view encoded_values,
                                            const uint8_t* non_nulls, uint32_t rows) const {
    PAIMON_ASSIGN_OR_RAISE(std::string encoded_nulls,
                           EncoderImpl(compression_).Bool(non_nulls, rows, /*depth=*/0));
    return WrapNullable(data_type, encoded_values, encoded_nulls, rows);
}

Result<std::string> Encoder::EncodeNullableBitmap(DataType data_type,
                                                  std::string_view encoded_values,
                                                  const uint8_t* non_null_bitmap,
                                                  uint32_t rows) const {
    PAIMON_ASSIGN_OR_RAISE(
        std::string encoded_nulls,
        EncoderImpl(compression_).BoolBitmap(non_null_bitmap, rows, /*depth=*/0));
    return WrapNullable(data_type, encoded_values, encoded_nulls, rows);
}

template Result<std::string> Encoder::EncodeNumeric<uint8_t>(DataType, const uint8_t*,
                                                             uint32_t) const;
template Result<std::string> Encoder::EncodeNumeric<uint16_t>(DataType, const uint16_t*,
                                                              uint32_t) const;
template Result<std::string> Encoder::EncodeNumeric<uint32_t>(DataType, const uint32_t*,
                                                              uint32_t) const;
template Result<std::string> Encoder::EncodeNumeric<uint64_t>(DataType, const uint64_t*,
                                                              uint32_t) const;

}  // namespace paimon::nimble
