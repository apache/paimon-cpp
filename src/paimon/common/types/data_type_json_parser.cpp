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

#include "paimon/common/types/data_type_json_parser.h"

#include <cctype>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <sstream>
#include <utility>
#include <vector>

#include "arrow/type.h"
#include "fmt/format.h"
#include "paimon/common/data/blob_utils.h"
#include "paimon/common/data/variant/variant_type_utils.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/types/data_type.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/common/types/vector_type.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/date_time_utils.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/data/decimal.h"
#include "paimon/data/timestamp.h"
#include "paimon/status.h"
#include "rapidjson/allocators.h"
#include "rapidjson/document.h"

namespace paimon {
namespace {
static constexpr char CHAR_BEGIN_SUBTYPE = '<';
static constexpr char CHAR_END_SUBTYPE = '>';
static constexpr char CHAR_BEGIN_PARAMETER = '(';
static constexpr char CHAR_END_PARAMETER = ')';
static constexpr char CHAR_LIST_SEPARATOR = ',';
static constexpr char CHAR_STRING = '\'';
static constexpr char CHAR_IDENTIFIER = '`';
static constexpr char CHAR_DOT = '.';

enum class TokenType : int32_t {
    // e.g. "ROW<"
    BEGIN_SUBTYPE = 1,
    // e.g. "ROW<..>"
    END_SUBTYPE,
    // e.g. "CHAR("
    BEGIN_PARAMETER,
    // e.g. "CHAR(...)"
    END_PARAMETER,
    // e.g. "ROW<INT,"
    LIST_SEPARATOR,
    // e.g. "ROW<name INT 'Comment'"
    LITERAL_STRING,
    // CHAR(12
    LITERAL_INT,
    // e.g. "CHAR" or "TO"
    KEYWORD,
    // e.g. "ROW<name" or "myCatalog.myDatabase"
    IDENTIFIER,
    // e.g. "myCatalog.myDatabase."
    IDENTIFIER_SEPARATOR
};

struct Token {
    Token(const TokenType& _type, int32_t _cursor_position, const std::string& _value)
        : type(_type), cursor_position(_cursor_position), value(_value) {}
    TokenType type;
    int32_t cursor_position;
    std::string value;
};

// Logical attributes not represented by the Arrow type are attached to the parsed field.
struct AtomicTypeAttributes {
    bool is_blob = false;
    bool is_variant = false;
    std::shared_ptr<arrow::Field> geospatial_field;
    std::optional<int32_t> time_precision;
};

// nullptr is returned in the case of parsing failed
Result<std::shared_ptr<arrow::DataType>> ParseAtomicType(const std::string& str, bool* nullable,
                                                         AtomicTypeAttributes* attributes);
std::vector<Token> Tokenize(const std::string& chars);
bool IsWhitespace(char character);
bool IsDelimiter(char character);
bool IsDigit(char c) {
    return c >= '0' && c <= '9';
}
int32_t ConsumeEscaped(const std::string& chars, int32_t cursor, char delimiter,
                       std::ostringstream& builder);
int32_t ConsumeInt(const std::string& chars, int32_t cursor, std::ostringstream& builder);
int32_t ConsumeIdentifier(const std::string& chars, int32_t cursor, std::ostringstream& builder);

// noted that keyword appears in Keyword is supposed to appear in KEYWORDS
enum class Keyword : int32_t {
    INVALID = 0,
    CHAR,
    VARCHAR,
    STRING,
    BOOLEAN,
    BINARY,
    VARBINARY,
    BYTES,
    DECIMAL,
    NUMERIC,
    DEC,
    TINYINT,
    SMALLINT,
    INT,
    INTEGER,
    BIGINT,
    FLOAT,
    DOUBLE,
    PRECISION,
    DATE,
    TIME,
    WITH,
    WITHOUT,
    LOCAL,
    ZONE,
    TIMESTAMP,
    TIMESTAMP_LTZ,
    INTERVAL,
    YEAR,
    MONTH,
    DAY,
    HOUR,
    MINUTE,
    SECOND,
    TO,
    ARRAY,
    MULTISET,
    MAP,
    ROW,
    BLOB,
    VARIANT,
    GEOMETRY,
    GEOGRAPHY,
    VECTOR,
    // NULL is keyword in c++
    NULL_,
    RAW,
    LEGACY,
    NOT
};

const std::map<std::string, Keyword>& Keywords() {
    static const std::map<std::string, Keyword> kKeywords = {
        {"CHAR", Keyword::CHAR},
        {"VARCHAR", Keyword::VARCHAR},
        {"STRING", Keyword::STRING},
        {"BOOLEAN", Keyword::BOOLEAN},
        {"BINARY", Keyword::BINARY},
        {"VARBINARY", Keyword::VARBINARY},
        {"BYTES", Keyword::BYTES},
        {"DECIMAL", Keyword::DECIMAL},
        {"NUMERIC", Keyword::NUMERIC},
        {"DEC", Keyword::DEC},
        {"TINYINT", Keyword::TINYINT},
        {"SMALLINT", Keyword::SMALLINT},
        {"INT", Keyword::INT},
        {"INTEGER", Keyword::INTEGER},
        {"BIGINT", Keyword::BIGINT},
        {"FLOAT", Keyword::FLOAT},
        {"DOUBLE", Keyword::DOUBLE},
        {"PRECISION", Keyword::PRECISION},
        {"DATE", Keyword::DATE},
        {"TIME", Keyword::TIME},
        {"WITH", Keyword::WITH},
        {"WITHOUT", Keyword::WITHOUT},
        {"LOCAL", Keyword::LOCAL},
        {"ZONE", Keyword::ZONE},
        {"TIMESTAMP", Keyword::TIMESTAMP},
        {"TIMESTAMP_LTZ", Keyword::TIMESTAMP_LTZ},
        {"INTERVAL", Keyword::INTERVAL},
        {"YEAR", Keyword::YEAR},
        {"MONTH", Keyword::MONTH},
        {"DAY", Keyword::DAY},
        {"HOUR", Keyword::HOUR},
        {"MINUTE", Keyword::MINUTE},
        {"SECOND", Keyword::SECOND},
        {"TO", Keyword::TO},
        {"ARRAY", Keyword::ARRAY},
        {"MULTISET", Keyword::MULTISET},
        {"MAP", Keyword::MAP},
        {"ROW", Keyword::ROW},
        {"BLOB", Keyword::BLOB},
        {"VARIANT", Keyword::VARIANT},
        {"GEOMETRY", Keyword::GEOMETRY},
        {"GEOGRAPHY", Keyword::GEOGRAPHY},
        {"VECTOR", Keyword::VECTOR},
        {"NULL", Keyword::NULL_},
        {"RAW", Keyword::RAW},
        {"LEGACY", Keyword::LEGACY},
        {"NOT", Keyword::NOT}};
    return kKeywords;
}

class TokenParser {
 public:
    TokenParser(const std::string& input_string, const std::vector<Token>& tokens)
        : input_string_(input_string), tokens_(tokens) {}

    Result<std::shared_ptr<arrow::DataType>> ParseTokens(bool* nullable,
                                                         AtomicTypeAttributes* attributes);

 private:
    inline const Token& GetToken() const {
        return tokens_[current_token_];
    }
    int32_t TokenAsInt() const {
        return std::stoi(GetToken().value);
    }
    Keyword TokenAsKeyword() const {
        return TokenAsKeyword(GetToken());
    }
    Keyword TokenAsKeyword(const Token& token) const {
        auto iter = Keywords().find(token.value);
        if (iter != Keywords().end()) {
            return iter->second;
        }
        return Keyword::INVALID;
    }
    bool HasRemainingTokens() const {
        return current_token_ + 1 < static_cast<int32_t>(tokens_.size());
    }

    Status NextToken();
    Status NextToken(TokenType type);
    Status NextToken(Keyword keyword);
    bool HasNextToken(const std::vector<TokenType>& types) const;
    bool HasNextToken(const std::vector<Keyword>& keywords) const;
    Result<bool> ParseNullability();
    Result<std::shared_ptr<arrow::DataType>> ParseTypeWithNullability(
        bool* nullable, AtomicTypeAttributes* attributes);
    Result<std::shared_ptr<arrow::DataType>> ParseTypeByKeyword(AtomicTypeAttributes* attributes);
    Result<int32_t> ParseStringLength();
    template <typename T>
    Result<std::shared_ptr<arrow::DataType>> ParseStringType();
    Result<std::shared_ptr<arrow::DataType>> ParseDecimalType();
    Result<std::shared_ptr<arrow::DataType>> ParseDoubleType();
    Result<std::shared_ptr<arrow::DataType>> ParseTimeType(AtomicTypeAttributes* attributes);
    Result<std::shared_ptr<arrow::DataType>> ParseTimestampType();
    Result<std::shared_ptr<arrow::DataType>> ParseTimestampLtzType();
    Result<std::shared_ptr<arrow::DataType>> ParseVectorType();
    Result<std::string> ParseGeospatialParameter();
    Result<std::shared_ptr<arrow::DataType>> ParseGeospatialType(bool geography,
                                                                 AtomicTypeAttributes* attributes);
    Result<int32_t> ParseOptionalPrecision(int32_t default_precision);

 private:
    std::string input_string_;
    std::vector<Token> tokens_;
    int32_t last_valid_token_ = -1;
    int32_t current_token_ = -1;
};

Result<std::shared_ptr<arrow::DataType>> ParseAtomicType(const std::string& str, bool* nullable,
                                                         AtomicTypeAttributes* attributes) {
    try {
        std::vector<Token> tokens = Tokenize(str);
        TokenParser converter(str, tokens);
        return converter.ParseTokens(nullable, attributes);
    } catch (...) {
        return Status::Invalid("parse atomic type failed.");
    }
}

std::vector<Token> Tokenize(const std::string& chars) {
    std::vector<Token> tokens;
    std::ostringstream builder;
    for (size_t cursor = 0; cursor < chars.length(); cursor++) {
        const auto& cur_char = chars[cursor];
        switch (cur_char) {
            case CHAR_BEGIN_SUBTYPE:
                tokens.emplace_back(TokenType::BEGIN_SUBTYPE, cursor,
                                    std::to_string(CHAR_BEGIN_SUBTYPE));
                break;
            case CHAR_END_SUBTYPE:
                tokens.emplace_back(TokenType::END_SUBTYPE, cursor,
                                    std::to_string(CHAR_END_SUBTYPE));
                break;
            case CHAR_BEGIN_PARAMETER:
                tokens.emplace_back(TokenType::BEGIN_PARAMETER, cursor,
                                    std::to_string(CHAR_BEGIN_PARAMETER));
                break;
            case CHAR_END_PARAMETER:
                tokens.emplace_back(TokenType::END_PARAMETER, cursor,
                                    std::to_string(CHAR_END_PARAMETER));
                break;
            case CHAR_LIST_SEPARATOR:
                tokens.emplace_back(TokenType::LIST_SEPARATOR, cursor,
                                    std::to_string(CHAR_LIST_SEPARATOR));
                break;
            case CHAR_DOT:
                tokens.emplace_back(TokenType::IDENTIFIER_SEPARATOR, cursor,
                                    std::to_string(CHAR_DOT));
                break;
            case CHAR_STRING:
                builder.str("");
                builder.clear();
                cursor = ConsumeEscaped(chars, cursor, CHAR_STRING, builder);
                tokens.emplace_back(TokenType::LITERAL_STRING, cursor, builder.str());
                break;
            case CHAR_IDENTIFIER:
                builder.str("");
                builder.clear();
                cursor = ConsumeEscaped(chars, cursor, CHAR_IDENTIFIER, builder);
                tokens.emplace_back(TokenType::IDENTIFIER, cursor, builder.str());
                break;
            default:
                if (IsWhitespace(cur_char)) {
                    continue;
                }
                if (IsDigit(cur_char)) {
                    builder.str("");
                    builder.clear();
                    cursor = ConsumeInt(chars, cursor, builder);
                    tokens.emplace_back(TokenType::LITERAL_INT, cursor, builder.str());
                    break;
                }
                builder.str("");
                builder.clear();
                cursor = ConsumeIdentifier(chars, cursor, builder);
                auto token = builder.str();
                std::string normalized_token = StringUtils::ToUpperCase(token);
                if (Keywords().find(normalized_token) != Keywords().end()) {
                    tokens.emplace_back(TokenType::KEYWORD, cursor, normalized_token);
                } else {
                    tokens.emplace_back(TokenType::IDENTIFIER, cursor, token);
                }
        }
    }
    return tokens;
}

bool IsWhitespace(char character) {
    return std::isspace(static_cast<unsigned char>(character));
}

bool IsDelimiter(char character) {
    return IsWhitespace(character) || character == CHAR_BEGIN_SUBTYPE ||
           character == CHAR_END_SUBTYPE || character == CHAR_BEGIN_PARAMETER ||
           character == CHAR_END_PARAMETER || character == CHAR_LIST_SEPARATOR ||
           character == CHAR_DOT;
}

int32_t ConsumeEscaped(const std::string& chars, int32_t cursor, char delimiter,
                       std::ostringstream& builder) {
    // skip delimiter
    cursor++;
    for (; cursor < static_cast<int32_t>(chars.length()); cursor++) {
        const char& cur_char = chars[cursor];
        if (cur_char == delimiter && cursor + 1 < static_cast<int32_t>(chars.length()) &&
            chars[cursor + 1] == delimiter) {
            // escaping of the escaping char e.g. "'Hello '' World'"
            cursor++;
            builder << cur_char;
        } else if (cur_char == delimiter) {
            break;
        } else {
            builder << cur_char;
        }
    }
    return cursor;
}

int32_t ConsumeInt(const std::string& chars, int32_t cursor, std::ostringstream& builder) {
    for (; cursor < static_cast<int32_t>(chars.length()) && IsDigit(chars[cursor]); cursor++) {
        builder << chars[cursor];
    }
    return cursor - 1;
}

int32_t ConsumeIdentifier(const std::string& chars, int32_t cursor, std::ostringstream& builder) {
    for (; cursor < static_cast<int32_t>(chars.length()) && !IsDelimiter(chars[cursor]); cursor++) {
        builder << chars[cursor];
    }
    return cursor - 1;
}

Result<std::shared_ptr<arrow::DataType>> TokenParser::ParseTokens(
    bool* nullable, AtomicTypeAttributes* attributes) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> type,
                           ParseTypeWithNullability(nullable, attributes));
    if (HasRemainingTokens()) {
        PAIMON_RETURN_NOT_OK(NextToken());
        return Status::Invalid(fmt::format("Unexpected token: {}", GetToken().value));
    }
    return type;
}

Status TokenParser::NextToken() {
    current_token_++;
    if (current_token_ >= static_cast<int32_t>(tokens_.size())) {
        return Status::Invalid("Unexpected end.");
    }
    last_valid_token_ = current_token_ - 1;
    return Status::OK();
}

Status TokenParser::NextToken(TokenType type) {
    PAIMON_RETURN_NOT_OK(NextToken());
    const auto& token = GetToken();
    if (token.type != type) {
        return Status::Invalid(fmt::format("< {} > expected but was < {} >.",
                                           static_cast<int32_t>(type),
                                           static_cast<int32_t>(token.type)));
    }
    return Status::OK();
}

Status TokenParser::NextToken(Keyword keyword) {
    PAIMON_RETURN_NOT_OK(NextToken(TokenType::KEYWORD));
    const auto& token = GetToken();
    if (Keywords().find(token.value) == Keywords().end() || keyword != TokenAsKeyword(token)) {
        return Status::Invalid(fmt::format("Keyword '{}' expected but was '{}'.",
                                           static_cast<int32_t>(keyword), token.value));
    }
    return Status::OK();
}

bool TokenParser::HasNextToken(const std::vector<TokenType>& types) const {
    if (current_token_ + types.size() + 1 > tokens_.size()) {
        return false;
    }
    for (size_t i = 0; i < types.size(); i++) {
        const auto& look_ahead = tokens_[current_token_ + i + 1];
        if (look_ahead.type != types[i]) {
            return false;
        }
    }
    return true;
}

bool TokenParser::HasNextToken(const std::vector<Keyword>& keywords) const {
    if (current_token_ + keywords.size() + 1 > tokens_.size()) {
        return false;
    }
    for (size_t i = 0; i < keywords.size(); i++) {
        const auto& look_ahead = tokens_[current_token_ + i + 1];
        if (look_ahead.type != TokenType::KEYWORD || keywords[i] != TokenAsKeyword(look_ahead)) {
            return false;
        }
    }
    return true;
}

Result<bool> TokenParser::ParseNullability() {
    // "NOT NULL"
    if (HasNextToken({Keyword::NOT, Keyword::NULL_})) {
        PAIMON_RETURN_NOT_OK(NextToken(Keyword::NOT));
        PAIMON_RETURN_NOT_OK(NextToken(Keyword::NULL_));
        return false;
    } else if (HasNextToken({Keyword::NULL_})) {
        // explicit "NULL"
        PAIMON_RETURN_NOT_OK(NextToken(Keyword::NULL_));
        return true;
    }
    // implicit "NULL"
    return true;
}

Result<std::shared_ptr<arrow::DataType>> TokenParser::ParseTypeWithNullability(
    bool* nullable, AtomicTypeAttributes* attributes) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> data_type,
                           ParseTypeByKeyword(attributes));
    PAIMON_ASSIGN_OR_RAISE(*nullable, ParseNullability());
    // special case: suffix notation for ARRAY types
    if (HasNextToken({Keyword::ARRAY}) || HasNextToken({Keyword::MULTISET})) {
        return Status::NotImplemented("not support for old version schema");
    }
    return data_type;
}

Result<std::shared_ptr<arrow::DataType>> TokenParser::ParseTypeByKeyword(
    AtomicTypeAttributes* attributes) {
    PAIMON_RETURN_NOT_OK(NextToken(TokenType::KEYWORD));
    switch (TokenAsKeyword()) {
        case Keyword::GEOMETRY:
        case Keyword::GEOGRAPHY:
            return ParseGeospatialType(TokenAsKeyword() == Keyword::GEOGRAPHY, attributes);
        case Keyword::CHAR:
        case Keyword::VARCHAR:
            return ParseStringType<arrow::StringType>();
        case Keyword::BINARY:
        case Keyword::VARBINARY:
            return ParseStringType<arrow::BinaryType>();
        case Keyword::BYTES:
            return arrow::binary();
        case Keyword::BLOB: {
            attributes->is_blob = true;
            return arrow::large_binary();
        }
        case Keyword::VARIANT: {
            attributes->is_variant = true;
            return VariantTypeUtils::UnshreddedStructType();
        }
        case Keyword::STRING:
            return arrow::utf8();
        case Keyword::BOOLEAN:
            return arrow::boolean();
        case Keyword::DECIMAL:
        case Keyword::NUMERIC:
        case Keyword::DEC:
            return ParseDecimalType();
        case Keyword::TINYINT:
            return arrow::int8();
        case Keyword::SMALLINT:
            return arrow::int16();
        case Keyword::INT:
        case Keyword::INTEGER:
            return arrow::int32();
        case Keyword::BIGINT:
            return arrow::int64();
        case Keyword::FLOAT:
            return arrow::float32();
        case Keyword::DOUBLE:
            return ParseDoubleType();
        case Keyword::DATE:
            return arrow::date32();
        case Keyword::TIME:
            return ParseTimeType(attributes);
        case Keyword::TIMESTAMP:
            return ParseTimestampType();
        case Keyword::TIMESTAMP_LTZ:
            return ParseTimestampLtzType();
        case Keyword::VECTOR:
            return ParseVectorType();
        default:
            return Status::Invalid(fmt::format("Unsupported type: {}", GetToken().value));
    }
}

Result<int32_t> TokenParser::ParseStringLength() {
    // explicit length
    if (HasNextToken({TokenType::BEGIN_PARAMETER})) {
        PAIMON_RETURN_NOT_OK(NextToken(TokenType::BEGIN_PARAMETER));
        PAIMON_RETURN_NOT_OK(NextToken(TokenType::LITERAL_INT));
        int64_t length = std::stoll(GetToken().value);
        if (length < 1 || length > std::numeric_limits<int32_t>::max()) {
            return Status::Invalid(
                fmt::format("length must be between 1 and {} (both inclusive), but was {}",
                            std::numeric_limits<int32_t>::max(), length));
        }
        PAIMON_RETURN_NOT_OK(NextToken(TokenType::END_PARAMETER));
        return static_cast<int32_t>(length);
    }
    // implicit length
    return -1;
}

template <typename T>
Result<std::shared_ptr<arrow::DataType>> TokenParser::ParseStringType() {
    PAIMON_ASSIGN_OR_RAISE([[maybe_unused]] int32_t length, ParseStringLength());
    return std::make_shared<T>();
}

Result<std::shared_ptr<arrow::DataType>> TokenParser::ParseDecimalType() {
    int32_t precision = Decimal::DEFAULT_PRECISION;
    int32_t scale = Decimal::DEFAULT_SCALE;
    if (HasNextToken({TokenType::BEGIN_PARAMETER})) {
        PAIMON_RETURN_NOT_OK(NextToken(TokenType::BEGIN_PARAMETER));
        PAIMON_RETURN_NOT_OK(NextToken(TokenType::LITERAL_INT));
        precision = TokenAsInt();
        if (HasNextToken({TokenType::LIST_SEPARATOR})) {
            PAIMON_RETURN_NOT_OK(NextToken(TokenType::LIST_SEPARATOR));
            PAIMON_RETURN_NOT_OK(NextToken(TokenType::LITERAL_INT));
            scale = TokenAsInt();
        }
        PAIMON_RETURN_NOT_OK(NextToken(TokenType::END_PARAMETER));
    }
    // `arrow::decimal128` aborts the process on a precision out of range, `Make` reports it.
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::DataType> type,
                                      arrow::Decimal128Type::Make(precision, scale));
    if (scale < 0 || scale > precision) {
        return Status::Invalid(fmt::format(
            "Decimal scale must be between 0 and the precision {} (both inclusive), but was {}",
            precision, scale));
    }
    return type;
}

Result<std::shared_ptr<arrow::DataType>> TokenParser::ParseDoubleType() {
    if (HasNextToken({Keyword::PRECISION})) {
        PAIMON_RETURN_NOT_OK(NextToken(Keyword::PRECISION));
    }
    return arrow::float64();
}

Result<std::shared_ptr<arrow::DataType>> TokenParser::ParseTimeType(
    AtomicTypeAttributes* attributes) {
    PAIMON_ASSIGN_OR_RAISE(int32_t precision, ParseOptionalPrecision(/*default_precision=*/0));
    if (precision < 0 || precision > 9) {
        return Status::Invalid("Time precision must be between 0 and 9 (both inclusive)");
    }
    if (HasNextToken({Keyword::WITHOUT})) {
        PAIMON_RETURN_NOT_OK(NextToken(Keyword::WITHOUT));
        PAIMON_RETURN_NOT_OK(NextToken(Keyword::TIME));
        PAIMON_RETURN_NOT_OK(NextToken(Keyword::ZONE));
    }
    // Paimon stores TIME as milliseconds of the day, including PyPaimon's TIME(0).
    attributes->time_precision = precision;
    return arrow::time32(arrow::TimeUnit::MILLI);
}

Result<std::shared_ptr<arrow::DataType>> TokenParser::ParseTimestampType() {
    PAIMON_ASSIGN_OR_RAISE(int32_t precision, ParseOptionalPrecision(Timestamp::DEFAULT_PRECISION));
    bool with_timezone = false;
    if (HasNextToken({Keyword::WITHOUT})) {
        PAIMON_RETURN_NOT_OK(NextToken(Keyword::WITHOUT));
        PAIMON_RETURN_NOT_OK(NextToken(Keyword::TIME));
        PAIMON_RETURN_NOT_OK(NextToken(Keyword::ZONE));
    } else if (HasNextToken({Keyword::WITH})) {
        PAIMON_RETURN_NOT_OK(NextToken(Keyword::WITH));
        if (HasNextToken({Keyword::LOCAL})) {
            PAIMON_RETURN_NOT_OK(NextToken(Keyword::LOCAL));
            PAIMON_RETURN_NOT_OK(NextToken(Keyword::TIME));
            PAIMON_RETURN_NOT_OK(NextToken(Keyword::ZONE));
            with_timezone = true;
        }
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> ts_type,
                           DateTimeUtils::GetTypeFromPrecision(precision, with_timezone));
    return ts_type;
}

Result<std::shared_ptr<arrow::DataType>> TokenParser::ParseTimestampLtzType() {
    PAIMON_ASSIGN_OR_RAISE(int32_t precision, ParseOptionalPrecision(Timestamp::DEFAULT_PRECISION));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> ts_type,
                           DateTimeUtils::GetTypeFromPrecision(precision, /*with_timezone=*/true));
    return ts_type;
}

Result<std::shared_ptr<arrow::DataType>> TokenParser::ParseVectorType() {
    PAIMON_RETURN_NOT_OK(NextToken(TokenType::BEGIN_SUBTYPE));
    bool element_nullable = true;
    AtomicTypeAttributes element_attributes;
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> element_type,
                           ParseTypeWithNullability(&element_nullable, &element_attributes));
    if (element_attributes.is_blob || element_attributes.is_variant ||
        !VectorType::IsValidElementType(element_type)) {
        return Status::Invalid(
            fmt::format("Invalid element type for vector: {}", element_type->ToString()));
    }
    PAIMON_RETURN_NOT_OK(NextToken(TokenType::LIST_SEPARATOR));
    PAIMON_RETURN_NOT_OK(NextToken(TokenType::LITERAL_INT));
    const std::string& length_token = GetToken().value;
    std::optional<int32_t> length = StringUtils::StringToValue<int32_t>(length_token);
    if (!length || length.value() < 1) {
        return Status::Invalid(
            fmt::format("Vector length must be between 1 and {} (both inclusive), but was {}",
                        std::numeric_limits<int32_t>::max(), length_token));
    }
    PAIMON_RETURN_NOT_OK(NextToken(TokenType::END_SUBTYPE));
    return arrow::fixed_size_list(arrow::field("item", element_type, element_nullable),
                                  length.value());
}

Result<std::string> TokenParser::ParseGeospatialParameter() {
    PAIMON_RETURN_NOT_OK(NextToken());
    const auto& token = GetToken();
    if (token.type == TokenType::KEYWORD) {
        return input_string_.substr(token.cursor_position + 1 - token.value.size(),
                                    token.value.size());
    }
    if (token.type == TokenType::IDENTIFIER || token.type == TokenType::LITERAL_STRING) {
        return token.value;
    }
    return Status::Invalid("Geospatial type parameter expected");
}

Result<std::shared_ptr<arrow::DataType>> TokenParser::ParseGeospatialType(
    bool geography, AtomicTypeAttributes* attributes) {
    std::string crs = GeospatialType::kDefaultCrs;
    std::string edges = GeospatialType::kDefaultEdges;
    if (HasNextToken({TokenType::BEGIN_PARAMETER})) {
        PAIMON_RETURN_NOT_OK(NextToken(TokenType::BEGIN_PARAMETER));
        PAIMON_ASSIGN_OR_RAISE(crs, ParseGeospatialParameter());
        if (geography && HasNextToken({TokenType::LIST_SEPARATOR})) {
            PAIMON_RETURN_NOT_OK(NextToken(TokenType::LIST_SEPARATOR));
            PAIMON_ASSIGN_OR_RAISE(edges, ParseGeospatialParameter());
        }
        PAIMON_RETURN_NOT_OK(NextToken(TokenType::END_PARAMETER));
    }
    PAIMON_ASSIGN_OR_RAISE(attributes->geospatial_field,
                           geography ? GeospatialType::GeographyField("", crs, edges)
                                     : GeospatialType::GeometryField("", crs));
    return arrow::binary();
}

Result<int32_t> TokenParser::ParseOptionalPrecision(int32_t default_precision) {
    auto precision = default_precision;
    if (HasNextToken({TokenType::BEGIN_PARAMETER})) {
        PAIMON_RETURN_NOT_OK(NextToken(TokenType::BEGIN_PARAMETER));
        PAIMON_RETURN_NOT_OK(NextToken(TokenType::LITERAL_INT));
        precision = TokenAsInt();
        PAIMON_RETURN_NOT_OK(NextToken(TokenType::END_PARAMETER));
    }
    return precision;
}
}  // namespace

Result<int32_t> DataTypeJsonParser::FieldIdAssigner::Assign(
    const std::optional<int32_t>& explicit_id) {
    // Mixing both forms would let a generated id collide with an explicit one.
    if (explicit_id.has_value()) {
        if (next_generated_id_ != 0) {
            return Status::Invalid("Partial field id is not allowed.");
        }
        has_explicit_id_ = true;
        return explicit_id.value();
    }
    if (has_explicit_id_) {
        return Status::Invalid("Partial field id is not allowed.");
    }
    return next_generated_id_++;
}

Result<std::shared_ptr<arrow::Field>> DataTypeJsonParser::ParseType(
    const std::string& name, const rapidjson::Value& type_json_value) {
    FieldIdAssigner field_id_assigner;
    return ParseType(name, type_json_value, &field_id_assigner);
}

Result<std::shared_ptr<arrow::Field>> DataTypeJsonParser::ParseType(
    const std::string& name, const rapidjson::Value& type_json_value,
    FieldIdAssigner* field_id_assigner) {
    if (type_json_value.IsString()) {
        return ParseAtomicTypeField(name, type_json_value);
    } else if (type_json_value.IsObject()) {
        return ParseComplexTypeField(name, type_json_value, field_id_assigner);
    }

    return Status::Invalid("cannot parse data type");
}

Result<DataField> DataTypeJsonParser::ParseDataField(const rapidjson::Value& field_json_value) {
    return ParseDataField(field_json_value, /*field_id_assigner=*/nullptr);
}

Result<DataField> DataTypeJsonParser::ParseDataField(const rapidjson::Value& field_json_value,
                                                     FieldIdAssigner* field_id_assigner) {
    if (!field_json_value.IsObject()) {
        return Status::Invalid("data field must be an object");
    }
    std::optional<int32_t> explicit_id;
    if (field_json_value.HasMember("id") && !field_json_value["id"].IsNull()) {
        if (!field_json_value["id"].IsInt()) {
            return Status::Invalid("value of key 'id' must be int");
        }
        explicit_id = field_json_value["id"].GetInt();
    }
    int32_t id = -1;
    if (field_id_assigner != nullptr) {
        PAIMON_ASSIGN_OR_RAISE(id, field_id_assigner->Assign(explicit_id));
    } else if (explicit_id.has_value()) {
        id = explicit_id.value();
    } else {
        return Status::Invalid("key 'id' must exist");
    }
    if (!field_json_value.HasMember("name")) {
        return Status::Invalid("key 'name' must exist");
    }
    const auto& name_value = field_json_value["name"];
    if (!name_value.IsString()) {
        return Status::Invalid("value of key 'name' must be string");
    }
    std::string name(name_value.GetString(), name_value.GetStringLength());
    if (!field_json_value.HasMember("type")) {
        return Status::Invalid("key 'type' must exist");
    }
    Result<std::shared_ptr<arrow::Field>> field_result =
        ParseType(name, field_json_value["type"], field_id_assigner);
    if (!field_result.ok()) {
        return Status::Invalid(
            fmt::format("parse data type failed, error msg: {}", field_result.status().ToString()));
    }
    std::optional<std::string> description;
    if (field_json_value.HasMember("description") && !field_json_value["description"].IsNull()) {
        const auto& description_value = field_json_value["description"];
        if (!description_value.IsString()) {
            return Status::Invalid("value of key 'description' must be string");
        }
        description =
            std::string(description_value.GetString(), description_value.GetStringLength());
    }
    return DataField(id, field_result.value(), description);
}

Result<std::shared_ptr<arrow::Field>> DataTypeJsonParser::ParseAtomicTypeField(
    const std::string& name, const rapidjson::Value& type_json_value) {
    bool nullable = true;
    AtomicTypeAttributes attributes;
    const std::string type_str(type_json_value.GetString(), type_json_value.GetStringLength());
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> type,
                           ParseAtomicType(type_str, &nullable, &attributes));
    if (attributes.geospatial_field) {
        return attributes.geospatial_field->WithName(name)->WithNullable(nullable);
    } else if (attributes.is_blob) {
        return BlobUtils::ToArrowField(name, nullable);
    } else if (attributes.is_variant) {
        return VariantTypeUtils::ToArrowField(name, nullable);
    } else if (attributes.time_precision) {
        return arrow::field(
            name, type, nullable,
            arrow::KeyValueMetadata::Make({DataType::kTimePrecision},
                                          {std::to_string(attributes.time_precision.value())}));
    } else {
        return arrow::field(name, type, nullable);
    }
}

Result<std::shared_ptr<arrow::Field>> DataTypeJsonParser::ParseComplexTypeField(
    const std::string& name, const rapidjson::Value& type_json_value,
    FieldIdAssigner* field_id_assigner) {
    if (!type_json_value.HasMember("type") || !type_json_value["type"].IsString()) {
        return Status::Invalid("complex data type must have a string type");
    }

    const auto& type_value = type_json_value["type"];
    const std::string type_str(type_value.GetString(), type_value.GetStringLength());
    if (type_str.find('\0') != std::string::npos) {
        return Status::Invalid("complex data type cannot contain a NUL byte");
    }
    bool nullable = true;
    if (type_json_value.HasMember("nullable") && type_json_value["nullable"].IsBool()) {
        nullable = type_json_value["nullable"].GetBool();
    } else {
        // Ignore "NOT NULL" inside angle brackets (e.g. "MAP<TINYINT NOT NULL, SMALLINT>").
        int32_t depth = 0;
        size_t top_level_start = 0;
        for (size_t i = 0; i < type_str.size(); ++i) {
            if (type_str[i] == '<') {
                ++depth;
            } else if (type_str[i] == '>' && depth > 0 && --depth == 0) {
                top_level_start = i + 1;
            }
        }
        if (depth == 0 && type_str.find("NOT NULL", top_level_start) != std::string::npos) {
            nullable = false;
        }
    }

    if (StringUtils::StartsWith(type_str, "ARRAY")) {
        return ParseArrayType(name, type_json_value, nullable, field_id_assigner);
    } else if (StringUtils::StartsWith(type_str, "VECTOR")) {
        return ParseVectorType(name, type_json_value, nullable, field_id_assigner);
    } else if (StringUtils::StartsWith(type_str, "MAP")) {
        return ParseMapType(name, type_json_value, nullable, field_id_assigner);
    } else if (StringUtils::StartsWith(type_str, "ROW")) {
        return ParseRowType(name, type_json_value, nullable, field_id_assigner);
    } else if (StringUtils::StartsWith(type_str, "MULTISET")) {
        return Status::NotImplemented("MULTISET is not supported");
    }

    return Status::Invalid("unknown complex data type: " + type_str);
}

Result<std::shared_ptr<arrow::Field>> DataTypeJsonParser::ParseArrayType(
    const std::string& name, const rapidjson::Value& type_json_value, bool nullable,
    FieldIdAssigner* field_id_assigner) {
    if (!type_json_value.HasMember("element")) {
        return Status::Invalid("array data type must have element");
    }

    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Field> element_field,
                           ParseType("item", type_json_value["element"], field_id_assigner));
    return arrow::field(name, arrow::list(element_field), nullable);
}

Result<std::shared_ptr<arrow::Field>> DataTypeJsonParser::ParseVectorType(
    const std::string& name, const rapidjson::Value& type_json_value, bool nullable,
    FieldIdAssigner* field_id_assigner) {
    if (!type_json_value.HasMember("element") || !type_json_value.HasMember("length")) {
        return Status::Invalid("vector data type must have element and length");
    }
    if (!type_json_value["length"].IsInt()) {
        return Status::Invalid("vector length must be an integer");
    }
    int32_t length = type_json_value["length"].GetInt();
    if (length < 1) {
        return Status::Invalid("Vector length must be between 1 and 2147483647 (both inclusive)");
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Field> element_field,
                           ParseType("item", type_json_value["element"], field_id_assigner));
    if (!VectorType::IsValidElementType(element_field->type())) {
        return Status::Invalid(
            fmt::format("Invalid element type for vector: {}", element_field->type()->ToString()));
    }
    return arrow::field(name, arrow::fixed_size_list(element_field, length), nullable);
}

Result<std::shared_ptr<arrow::Field>> DataTypeJsonParser::ParseMapType(
    const std::string& name, const rapidjson::Value& type_json_value, bool nullable,
    FieldIdAssigner* field_id_assigner) {
    if (!type_json_value.HasMember("key") || !type_json_value.HasMember("value")) {
        return Status::Invalid("map data type must have key and value");
    }

    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Field> key,
                           ParseType("key", type_json_value["key"], field_id_assigner));

    // NOTE: Unlike Java Paimon, this C++ implementation does not support nullable keys in
    // MapType. This is a limitation of Apache Arrow, which does not allow null keys in its
    // MapType. As a result, we explicitly set `nullable = false` for the map key, regardless of
    // the original schema. Please be aware of this behavioral difference when migrating or
    // interoperating with Java Paimon.
    key = key->WithNullable(false);
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::Field> value,
                           ParseType("value", type_json_value["value"], field_id_assigner));
    return arrow::field(name, std::make_shared<arrow::MapType>(key, value), nullable);
}

Result<std::shared_ptr<arrow::Field>> DataTypeJsonParser::ParseRowType(
    const std::string& name, const rapidjson::Value& type_json_value, bool nullable,
    FieldIdAssigner* field_id_assigner) {
    if (!type_json_value.HasMember("fields") || !type_json_value["fields"].IsArray()) {
        return Status::Invalid("row data type must have fields");
    }
    const auto& field_json_array = type_json_value["fields"].GetArray();
    std::vector<DataField> data_fields;
    data_fields.reserve(field_json_array.Size());
    for (const auto& field_json_value : field_json_array) {
        PAIMON_ASSIGN_OR_RAISE(DataField data_field,
                               ParseDataField(field_json_value, field_id_assigner));
        data_fields.push_back(std::move(data_field));
    }

    auto struct_type = DataField::ConvertDataFieldsToArrowStructType(data_fields);
    return arrow::field(name, struct_type, nullable);
}

}  // namespace paimon
