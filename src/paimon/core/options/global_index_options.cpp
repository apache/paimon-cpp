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

#include "paimon/core/options/global_index_options.h"

#include <optional>
#include <string_view>
#include <utility>

#include "fmt/format.h"
#include "fmt/ranges.h"
#include "paimon/common/data/variant/variant_json_utils.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/status.h"
#include "rapidjson/document.h"
#include "rapidjson/reader.h"
#include "rapidjson/stringbuffer.h"
#include "rapidjson/writer.h"

namespace paimon {
namespace {
constexpr char kFullTextIndexType[] = "full-text";
constexpr char kFullTextAlgorithmPrefix[] = "full-text.";
constexpr char kFieldScopedPrefix[] = "fields.";
constexpr char kSharedFieldOptionsSuffix[] = "index-options";
constexpr char kSortedIndexPrefix[] = "sorted-index.";

bool IsVectorIndexType(const std::string& type) {
    return type != "btree" && type != "bitmap" && type != "multivalue" &&
           type != kFullTextIndexType && type != "fm" && type != "rtree";
}

std::string FormatJsonNumberLikeJava(std::string_view raw) {
    if (raw.find_first_of(".eE") == std::string_view::npos) {
        return raw == "-0" ? "0" : std::string(raw);
    }
    rapidjson::Document number_doc;
    number_doc.Parse<rapidjson::kParseFullPrecisionFlag>(raw.data(), raw.size());
    if (!number_doc.HasParseError() && number_doc.IsNumber()) {
        return VariantJsonUtils::JavaDoubleToString(number_doc.GetDouble());
    }
    return std::string(raw);
}

struct JsonNode {
    enum class Kind { kNull, kBool, kNumber, kString, kArray, kObject };

    Kind kind = Kind::kNull;
    std::string text;
    std::vector<JsonNode> array_items;
    LinkedHashMap<std::string, JsonNode> object_members;
};

class JsonOptionsHandler
    : public rapidjson::BaseReaderHandler<rapidjson::UTF8<>, JsonOptionsHandler> {
 public:
    bool Null() {
        return AddValue(JsonNode{JsonNode::Kind::kNull, "", {}, {}});
    }

    bool Bool(bool value) {
        return AddValue(JsonNode{JsonNode::Kind::kBool, value ? "true" : "false", {}, {}});
    }

    bool RawNumber(const char* str, rapidjson::SizeType length, bool /*copy*/) {
        return AddValue(JsonNode{
            JsonNode::Kind::kNumber,
            FormatJsonNumberLikeJava(std::string_view(str, length)),
            {},
            {},
        });
    }

    bool String(const char* str, rapidjson::SizeType length, bool /*copy*/) {
        return AddValue(JsonNode{JsonNode::Kind::kString, std::string(str, length), {}, {}});
    }

    bool StartObject() {
        stack_.push_back(JsonNode{JsonNode::Kind::kObject, "", {}, {}});
        return true;
    }

    bool Key(const char* str, rapidjson::SizeType length, bool /*copy*/) {
        if (stack_.empty() || stack_.back().kind != JsonNode::Kind::kObject) {
            return false;
        }
        pending_keys_.emplace_back(str, length);
        return true;
    }

    bool EndObject(rapidjson::SizeType /*member_count*/) {
        return FinishContainer(JsonNode::Kind::kObject);
    }

    bool StartArray() {
        if (stack_.empty()) {
            return false;
        }
        stack_.push_back(JsonNode{JsonNode::Kind::kArray, "", {}, {}});
        return true;
    }

    bool EndArray(rapidjson::SizeType /*element_count*/) {
        return FinishContainer(JsonNode::Kind::kArray);
    }

    const std::optional<JsonNode>& Root() const {
        return root_;
    }

 private:
    bool AddValue(JsonNode node) {
        if (stack_.empty()) {
            return false;
        }
        JsonNode& parent = stack_.back();
        if (parent.kind == JsonNode::Kind::kArray) {
            parent.array_items.push_back(std::move(node));
            return true;
        }
        if (parent.kind == JsonNode::Kind::kObject && !pending_keys_.empty()) {
            std::string key = std::move(pending_keys_.back());
            pending_keys_.pop_back();
            parent.object_members.insert_or_assign(key, std::move(node));
            return true;
        }
        return false;
    }

    bool FinishContainer(JsonNode::Kind expected_kind) {
        if (stack_.empty() || stack_.back().kind != expected_kind) {
            return false;
        }
        JsonNode completed = std::move(stack_.back());
        stack_.pop_back();
        if (stack_.empty()) {
            root_ = std::move(completed);
            return true;
        }
        return AddValue(std::move(completed));
    }

    std::vector<JsonNode> stack_;
    std::vector<std::string> pending_keys_;
    std::optional<JsonNode> root_;
};

void WriteJsonNode(const JsonNode& node, rapidjson::Writer<rapidjson::StringBuffer>* writer) {
    switch (node.kind) {
        case JsonNode::Kind::kNull:
            writer->Null();
            return;
        case JsonNode::Kind::kBool:
            writer->Bool(node.text == "true");
            return;
        case JsonNode::Kind::kNumber:
            writer->RawValue(node.text.data(), node.text.size(), rapidjson::kNumberType);
            return;
        case JsonNode::Kind::kString:
            writer->String(node.text.data(), static_cast<rapidjson::SizeType>(node.text.size()));
            return;
        case JsonNode::Kind::kArray:
            writer->StartArray();
            for (const JsonNode& item : node.array_items) {
                WriteJsonNode(item, writer);
            }
            writer->EndArray();
            return;
        case JsonNode::Kind::kObject:
            writer->StartObject();
            for (const auto& [key, value] : node.object_members) {
                writer->Key(key.data(), static_cast<rapidjson::SizeType>(key.size()));
                WriteJsonNode(value, writer);
            }
            writer->EndObject();
            return;
    }
}

std::string SerializeOptionValue(const JsonNode& node, bool join_full_text_arrays) {
    if (join_full_text_arrays && node.kind == JsonNode::Kind::kArray) {
        std::vector<std::string> elements;
        elements.reserve(node.array_items.size());
        for (const JsonNode& item : node.array_items) {
            if (item.kind == JsonNode::Kind::kObject || item.kind == JsonNode::Kind::kArray) {
                // Jackson's JsonNode.asText() returns an empty string for container nodes.
                elements.emplace_back("");
            } else if (item.kind == JsonNode::Kind::kNull) {
                elements.emplace_back("null");
            } else {
                elements.push_back(item.text);
            }
        }
        return fmt::format("{}", fmt::join(elements, ";"));
    }
    if (node.kind == JsonNode::Kind::kString || node.kind == JsonNode::Kind::kBool ||
        node.kind == JsonNode::Kind::kNumber) {
        return node.text;
    }
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    WriteJsonNode(node, &writer);
    return std::string(buffer.GetString(), buffer.GetSize());
}
}  // namespace

std::string GlobalIndexOptions::IndexColumnsOptionKey(
    const std::map<std::string, std::string>& options, const std::string& type) {
    std::string plural_key = fmt::format("global-index.{}.index-columns", type);
    if (options.find(plural_key) != options.end()) {
        return plural_key;
    }
    std::string singular_key = fmt::format("global-index.{}.index-column", type);
    if (options.find(singular_key) != options.end()) {
        return singular_key;
    }
    std::string legacy_key = fmt::format("pk-{}.index.columns", type);
    if (options.find(legacy_key) != options.end()) {
        return legacy_key;
    }
    return plural_key;
}

std::vector<std::string> GlobalIndexOptions::IndexColumns(
    const std::map<std::string, std::string>& options, const std::string& type) {
    auto iter = options.find(IndexColumnsOptionKey(options, type));
    if (iter == options.end()) {
        return {};
    }
    std::vector<std::string> columns = StringUtils::Split(iter->second, ",", false);
    for (std::string& column : columns) {
        StringUtils::Trim(&column);
    }
    return columns;
}

Result<LinkedHashMap<std::string, std::string>> GlobalIndexOptions::ParseIndexOptions(
    const std::string& serialized, const std::string& option_key, const std::string& type) {
    // RapidJSON treats an unescaped NUL as end-of-input, even with an explicit length.
    if (serialized.find('\0') != std::string::npos) {
        return Status::Invalid(
            fmt::format("{} must be a JSON object of option key-value pairs.", option_key));
    }
    rapidjson::MemoryStream stream(serialized.data(), serialized.size());
    rapidjson::Reader reader;
    JsonOptionsHandler handler;
    rapidjson::ParseResult parse_result =
        reader.Parse<rapidjson::kParseNumbersAsStringsFlag>(stream, handler);
    if (parse_result.IsError() || !handler.Root().has_value() ||
        handler.Root()->kind != JsonNode::Kind::kObject) {
        return Status::Invalid(
            fmt::format("{} must be a JSON object of option key-value pairs.", option_key));
    }
    bool use_shared_options = StringUtils::EndsWith(option_key, ".index-options");
    bool join_full_text_arrays = use_shared_options && type == kFullTextIndexType;
    LinkedHashMap<std::string, std::string> parsed_options;
    for (const auto& [key, node] : handler.Root()->object_members) {
        if (node.kind == JsonNode::Kind::kNull) {
            return Status::Invalid(
                fmt::format("{} value for key {} must not be null.", option_key, key));
        }
        parsed_options.insert_or_assign(key, SerializeOptionValue(node, join_full_text_arrays));
    }
    return parsed_options;
}

Result<std::map<std::string, std::string>> GlobalIndexOptions::ResolveIndexOptions(
    const std::map<std::string, std::string>& table_options, const std::string& type,
    const std::string& column) {
    std::map<std::string, std::string> resolved_options = table_options;
    if (type.empty()) {
        return resolved_options;
    }
    bool is_vector = IsVectorIndexType(type);
    std::string prefix = (is_vector || type == kFullTextIndexType) ? fmt::format("{}.", type)
                                                                   : fmt::format("{}-index.", type);
    std::string field_prefix = fmt::format("{}{}.", kFieldScopedPrefix, column);
    std::string shared_key = fmt::format("{}{}", field_prefix, kSharedFieldOptionsSuffix);
    bool use_shared_options = table_options.find(shared_key) != table_options.end();
    std::string option_key = use_shared_options ? shared_key
                                                : fmt::format("{}pk-{}.index.options", field_prefix,
                                                              is_vector ? "vector" : type);
    auto iter = table_options.find(option_key);
    if (iter != table_options.end() && !StringUtils::IsEmptyAfterTrim(iter->second)) {
        using ParsedOptionMap = LinkedHashMap<std::string, std::string>;
        PAIMON_ASSIGN_OR_RAISE(ParsedOptionMap parsed_options,
                               ParseIndexOptions(iter->second, option_key, type));
        for (const auto& [key, value] : parsed_options) {
            if (StringUtils::IsEmptyAfterTrim(key)) {
                return Status::Invalid(fmt::format("{} contains an empty option key.", option_key));
            }
            std::string qualified_key =
                StringUtils::StartsWith(key, prefix) ||
                        StringUtils::StartsWith(key, kFieldScopedPrefix) ||
                        (use_shared_options && StringUtils::StartsWith(key, kSortedIndexPrefix))
                    ? key
                    : prefix + key;
            if (!use_shared_options) {
                auto previous = resolved_options.find(qualified_key);
                if (previous != resolved_options.end() && previous->second != value) {
                    return Status::Invalid(fmt::format("{} defines conflicting values for {}.",
                                                       option_key, qualified_key));
                }
            }
            resolved_options[qualified_key] = value;
            if (is_vector && use_shared_options && StringUtils::StartsWith(qualified_key, prefix)) {
                // Native vector implementations also accept the flat field syntax.
                std::string short_key = qualified_key.substr(prefix.size());
                resolved_options[field_prefix + short_key] = value;
            }
        }
    }
    return resolved_options;
}

Result<std::map<std::string, std::string>> GlobalIndexOptions::FullTextIndexOptions(
    const std::map<std::string, std::string>& table_options, const std::string& column) {
    using OptionMap = std::map<std::string, std::string>;
    PAIMON_ASSIGN_OR_RAISE(OptionMap resolved_options,
                           ResolveIndexOptions(table_options, kFullTextIndexType, column));
    OptionMap full_text_options;
    for (auto& [key, value] : resolved_options) {
        if (StringUtils::StartsWith(key, kFullTextAlgorithmPrefix)) {
            full_text_options.emplace(key, std::move(value));
        }
    }
    return full_text_options;
}

}  // namespace paimon
