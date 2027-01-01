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

#include "paimon/core/index/pk/primary_key_index_definitions.h"

#include <functional>
#include <optional>
#include <set>
#include <string_view>
#include <utility>

#include "fmt/format.h"
#include "fmt/ranges.h"
#include "paimon/common/data/variant/variant_json_utils.h"
#include "paimon/common/global_index/btree/btree_defs.h"
#include "paimon/common/utils/linked_hash_map.h"
#include "paimon/common/utils/object_utils.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/defs.h"
#include "rapidjson/document.h"
#include "rapidjson/reader.h"
#include "rapidjson/stringbuffer.h"
#include "rapidjson/writer.h"

namespace paimon {
namespace {
using IndexOptions = std::map<std::string, std::string>;

constexpr char kBitmapIndexType[] = "bitmap";
constexpr char kFullTextIndexType[] = "full-text";
constexpr char kBTreeOptionFamily[] = "pk-btree";
constexpr char kBitmapOptionFamily[] = "pk-bitmap";
constexpr char kFullTextOptionFamily[] = "pk-full-text";
constexpr char kBTreeAlgorithmPrefix[] = "btree-index.";
constexpr char kBitmapAlgorithmPrefix[] = "bitmap-index.";
constexpr char kFullTextAlgorithmPrefix[] = "full-text.";
constexpr char kFullTextIndexColumnSingularKey[] = "global-index.full-text.index-column";
constexpr char kFieldScopedPrefix[] = "fields.";
constexpr char kSharedFieldOptionsSuffix[] = "index-options";
constexpr char kSortedIndexPrefix[] = "sorted-index.";
constexpr char kRecordsPerRangeKey[] = "sorted-index.records-per-range";

const char* FullTextIndexColumnsOptionKey(const std::map<std::string, std::string>& options) {
    if (options.find(Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS) != options.end()) {
        return Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS;
    }
    if (options.find(kFullTextIndexColumnSingularKey) != options.end()) {
        return kFullTextIndexColumnSingularKey;
    }
    if (options.find(Options::PK_FULL_TEXT_INDEX_COLUMNS) != options.end()) {
        return Options::PK_FULL_TEXT_INDEX_COLUMNS;
    }
    return Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS;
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

struct FullTextJsonNode {
    enum class Kind { kNull, kBool, kNumber, kString, kArray, kObject };

    Kind kind = Kind::kNull;
    std::string text;
    std::vector<FullTextJsonNode> array_items;
    LinkedHashMap<std::string, FullTextJsonNode> object_members;
};

class FullTextJsonOptionsHandler
    : public rapidjson::BaseReaderHandler<rapidjson::UTF8<>, FullTextJsonOptionsHandler> {
 public:
    bool Null() {
        return AddValue(FullTextJsonNode{FullTextJsonNode::Kind::kNull, "", {}, {}});
    }

    bool Bool(bool value) {
        return AddValue(
            FullTextJsonNode{FullTextJsonNode::Kind::kBool, value ? "true" : "false", {}, {}});
    }

    bool RawNumber(const char* str, rapidjson::SizeType length, bool /*copy*/) {
        return AddValue(FullTextJsonNode{
            FullTextJsonNode::Kind::kNumber,
            FormatJsonNumberLikeJava(std::string_view(str, length)),
            {},
            {},
        });
    }

    bool String(const char* str, rapidjson::SizeType length, bool /*copy*/) {
        return AddValue(
            FullTextJsonNode{FullTextJsonNode::Kind::kString, std::string(str, length), {}, {}});
    }

    bool StartObject() {
        stack_.push_back(FullTextJsonNode{FullTextJsonNode::Kind::kObject, "", {}, {}});
        return true;
    }

    bool Key(const char* str, rapidjson::SizeType length, bool /*copy*/) {
        if (stack_.empty() || stack_.back().kind != FullTextJsonNode::Kind::kObject) {
            return false;
        }
        pending_keys_.emplace_back(str, length);
        return true;
    }

    bool EndObject(rapidjson::SizeType /*member_count*/) {
        return FinishContainer(FullTextJsonNode::Kind::kObject);
    }

    bool StartArray() {
        if (stack_.empty()) {
            return false;
        }
        stack_.push_back(FullTextJsonNode{FullTextJsonNode::Kind::kArray, "", {}, {}});
        return true;
    }

    bool EndArray(rapidjson::SizeType /*element_count*/) {
        return FinishContainer(FullTextJsonNode::Kind::kArray);
    }

    const std::optional<FullTextJsonNode>& Root() const {
        return root_;
    }

 private:
    bool AddValue(FullTextJsonNode node) {
        if (stack_.empty()) {
            return false;
        }
        FullTextJsonNode& parent = stack_.back();
        if (parent.kind == FullTextJsonNode::Kind::kArray) {
            parent.array_items.push_back(std::move(node));
            return true;
        }
        if (parent.kind == FullTextJsonNode::Kind::kObject && !pending_keys_.empty()) {
            std::string key = std::move(pending_keys_.back());
            pending_keys_.pop_back();
            parent.object_members.insert_or_assign(key, std::move(node));
            return true;
        }
        return false;
    }

    bool FinishContainer(FullTextJsonNode::Kind expected_kind) {
        if (stack_.empty() || stack_.back().kind != expected_kind) {
            return false;
        }
        FullTextJsonNode completed = std::move(stack_.back());
        stack_.pop_back();
        if (stack_.empty()) {
            root_ = std::move(completed);
            return true;
        }
        return AddValue(std::move(completed));
    }

    std::vector<FullTextJsonNode> stack_;
    std::vector<std::string> pending_keys_;
    std::optional<FullTextJsonNode> root_;
};

void WriteFullTextJsonNode(const FullTextJsonNode& node,
                           rapidjson::Writer<rapidjson::StringBuffer>* writer) {
    switch (node.kind) {
        case FullTextJsonNode::Kind::kNull:
            writer->Null();
            return;
        case FullTextJsonNode::Kind::kBool:
            writer->Bool(node.text == "true");
            return;
        case FullTextJsonNode::Kind::kNumber:
            writer->RawValue(node.text.data(), node.text.size(), rapidjson::kNumberType);
            return;
        case FullTextJsonNode::Kind::kString:
            writer->String(node.text.data(), static_cast<rapidjson::SizeType>(node.text.size()));
            return;
        case FullTextJsonNode::Kind::kArray:
            writer->StartArray();
            for (const FullTextJsonNode& item : node.array_items) {
                WriteFullTextJsonNode(item, writer);
            }
            writer->EndArray();
            return;
        case FullTextJsonNode::Kind::kObject:
            writer->StartObject();
            for (const auto& [key, value] : node.object_members) {
                writer->Key(key.data(), static_cast<rapidjson::SizeType>(key.size()));
                WriteFullTextJsonNode(value, writer);
            }
            writer->EndObject();
            return;
    }
}

std::string SerializeFullTextOptionValue(const FullTextJsonNode& node, bool use_shared_options) {
    if (use_shared_options && node.kind == FullTextJsonNode::Kind::kArray) {
        std::vector<std::string> elements;
        elements.reserve(node.array_items.size());
        for (const FullTextJsonNode& item : node.array_items) {
            if (item.kind == FullTextJsonNode::Kind::kObject ||
                item.kind == FullTextJsonNode::Kind::kArray) {
                // Jackson's JsonNode.asText() returns an empty string for container nodes.
                elements.emplace_back("");
            } else if (item.kind == FullTextJsonNode::Kind::kNull) {
                elements.emplace_back("null");
            } else {
                elements.push_back(item.text);
            }
        }
        return fmt::format("{}", fmt::join(elements, ";"));
    }
    if (node.kind == FullTextJsonNode::Kind::kString ||
        node.kind == FullTextJsonNode::Kind::kBool ||
        node.kind == FullTextJsonNode::Kind::kNumber) {
        return node.text;
    }
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    WriteFullTextJsonNode(node, &writer);
    return std::string(buffer.GetString(), buffer.GetSize());
}

std::vector<std::string> IndexColumns(const std::map<std::string, std::string>& options,
                                      const char* option_key) {
    auto iter = options.find(option_key);
    if (iter == options.end()) {
        return {};
    }
    std::vector<std::string> columns = StringUtils::Split(iter->second, ",", false);
    for (std::string& column : columns) {
        StringUtils::Trim(&column);
    }
    return columns;
}

Status AddUniqueColumns(const std::vector<std::string>& columns,
                        const std::function<Status(const std::string&)>& on_duplicate,
                        std::set<std::string>* unique_columns) {
    for (const std::string& column : columns) {
        if (!unique_columns->insert(column).second) {
            return on_duplicate(column);
        }
    }
    return Status::OK();
}

Status ValidateNoDuplicates(const std::vector<std::string>& columns, const char* option_key) {
    std::set<std::string> unique_columns;
    return AddUniqueColumns(
        columns,
        [option_key](const std::string& column) {
            return Status::Invalid(
                fmt::format("{} contains duplicate column '{}'.", option_key, column));
        },
        &unique_columns);
}

Status ValidateUniqueColumns(const std::vector<std::string>& columns,
                             std::set<std::string>* indexed_columns) {
    return AddUniqueColumns(
        columns,
        [](const std::string& column) {
            return Status::Invalid(
                fmt::format("Column '{}' can own at most one primary-key index.", column));
        },
        indexed_columns);
}

/// Resolves the effective option map of one sorted-index definition: table options first,
/// then the field-scoped JSON options with unqualified keys prefixed by the algorithm
/// prefix, mirroring Java `CoreOptions#sortedIndexOptions`.
Result<IndexOptions> SortedIndexOptions(const IndexOptions& table_options,
                                        const std::string& column, const char* option_family,
                                        const char* algorithm_prefix) {
    IndexOptions resolved_options = table_options;
    resolved_options.erase(kRecordsPerRangeKey);
    std::string option_key =
        fmt::format("{}{}.{}.index.options", kFieldScopedPrefix, column, option_family);
    auto iter = table_options.find(option_key);
    if (iter == table_options.end() || StringUtils::IsEmptyAfterTrim(iter->second)) {
        return resolved_options;
    }

    rapidjson::Document document;
    document.Parse(iter->second.c_str());
    if (document.HasParseError() || !document.IsObject()) {
        return Status::Invalid(
            fmt::format("{} must be a JSON object of option key-value pairs.", option_key));
    }
    for (auto member = document.MemberBegin(); member != document.MemberEnd(); ++member) {
        if (!member->name.IsString()) {
            return Status::Invalid(fmt::format("{} contains an empty option key.", option_key));
        }
        std::string key = member->name.GetString();
        if (StringUtils::IsEmptyAfterTrim(key)) {
            return Status::Invalid(fmt::format("{} contains an empty option key.", option_key));
        }
        if (member->value.IsNull()) {
            return Status::Invalid(
                fmt::format("{} value for key {} must not be null.", option_key, key));
        }
        if (member->value.IsObject() || member->value.IsArray()) {
            return Status::Invalid(
                fmt::format("{} must be a JSON object of option key-value pairs.", option_key));
        }
        std::string value;
        if (member->value.IsString()) {
            value = member->value.GetString();
        } else {
            // Java's parseJsonMap(..., String.class) coerces scalar JSON values (numbers,
            // booleans) to their text form, so `{"compression-level":3}` is valid there.
            rapidjson::StringBuffer buffer;
            rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
            member->value.Accept(writer);
            value = buffer.GetString();
        }
        std::string qualified_key = StringUtils::StartsWith(key, algorithm_prefix) ||
                                            StringUtils::StartsWith(key, kFieldScopedPrefix)
                                        ? key
                                        : algorithm_prefix + key;
        auto previous = resolved_options.find(qualified_key);
        if (previous != resolved_options.end() && previous->second != value) {
            return Status::Invalid(
                fmt::format("{} defines conflicting values for {}.", option_key, qualified_key));
        }
        resolved_options[qualified_key] = std::move(value);
    }
    return resolved_options;
}

Result<PrimaryKeyIndexDefinition> CreateBTreeDefinition(const DataField& field,
                                                        const IndexOptions& table_options) {
    PAIMON_ASSIGN_OR_RAISE(
        IndexOptions definition_options,
        SortedIndexOptions(table_options, field.Name(), kBTreeOptionFamily, kBTreeAlgorithmPrefix));
    return PrimaryKeyIndexDefinition(field.Name(), field.Id(), BtreeDefs::kIdentifier,
                                     PrimaryKeyIndexDefinition::Family::BTREE,
                                     std::move(definition_options));
}

/// Resolves the effective `full-text.*` option map of one full-text index definition,
/// mirroring Java `CoreOptions#fullTextIndexOptions` and `CoreOptions#globalIndexOptions`;
/// rejects null values in both shared and legacy field option JSON (stricter than Java's
/// legacy `JsonSerdeUtil#parseJsonMap`).
Result<IndexOptions> FullTextIndexOptions(const IndexOptions& table_options,
                                          const std::string& column) {
    IndexOptions resolved_options = table_options;
    std::string shared_key =
        fmt::format("{}{}.{}", kFieldScopedPrefix, column, kSharedFieldOptionsSuffix);
    bool use_shared_options = table_options.find(shared_key) != table_options.end();
    std::string option_key = use_shared_options
                                 ? shared_key
                                 : fmt::format("{}{}.{}.index.options", kFieldScopedPrefix, column,
                                               kFullTextOptionFamily);
    auto iter = table_options.find(option_key);
    if (iter != table_options.end() && !StringUtils::IsEmptyAfterTrim(iter->second)) {
        // RapidJSON treats an unescaped NUL as end-of-input, even with an explicit length.
        if (iter->second.find('\0') != std::string::npos) {
            return Status::Invalid(
                fmt::format("{} must be a JSON object of option key-value pairs.", option_key));
        }
        rapidjson::MemoryStream stream(iter->second.data(), iter->second.size());
        rapidjson::Reader reader;
        FullTextJsonOptionsHandler handler;
        rapidjson::ParseResult parse_result =
            reader.Parse<rapidjson::kParseNumbersAsStringsFlag>(stream, handler);
        if (parse_result.IsError() || !handler.Root().has_value() ||
            handler.Root()->kind != FullTextJsonNode::Kind::kObject) {
            return Status::Invalid(
                fmt::format("{} must be a JSON object of option key-value pairs.", option_key));
        }
        for (const auto& [key, node] : handler.Root()->object_members) {
            if (StringUtils::IsEmptyAfterTrim(key)) {
                return Status::Invalid(fmt::format("{} contains an empty option key.", option_key));
            }
            if (node.kind == FullTextJsonNode::Kind::kNull) {
                return Status::Invalid(
                    fmt::format("{} value for key {} must not be null.", option_key, key));
            }
            std::string value = SerializeFullTextOptionValue(node, use_shared_options);
            std::string qualified_key =
                StringUtils::StartsWith(key, kFullTextAlgorithmPrefix) ||
                        StringUtils::StartsWith(key, kFieldScopedPrefix) ||
                        (use_shared_options && StringUtils::StartsWith(key, kSortedIndexPrefix))
                    ? key
                    : kFullTextAlgorithmPrefix + key;
            if (!use_shared_options) {
                auto previous = resolved_options.find(qualified_key);
                if (previous != resolved_options.end() && previous->second != value) {
                    return Status::Invalid(fmt::format("{} defines conflicting values for {}.",
                                                       option_key, qualified_key));
                }
            }
            resolved_options[qualified_key] = std::move(value);
        }
    }

    IndexOptions full_text_options;
    for (auto& [key, value] : resolved_options) {
        if (StringUtils::StartsWith(key, kFullTextAlgorithmPrefix)) {
            full_text_options.emplace(key, std::move(value));
        }
    }
    return full_text_options;
}

}  // namespace

Result<PrimaryKeyIndexDefinitions> PrimaryKeyIndexDefinitions::Create(const TableSchema& schema) {
    const std::map<std::string, std::string>& options = schema.Options();
    std::vector<std::string> vector_columns =
        IndexColumns(options, Options::PK_VECTOR_INDEX_COLUMNS);
    std::vector<std::string> btree_columns = IndexColumns(options, Options::PK_BTREE_INDEX_COLUMNS);
    std::vector<std::string> bitmap_columns =
        IndexColumns(options, Options::PK_BITMAP_INDEX_COLUMNS);
    const char* full_text_option_key = FullTextIndexColumnsOptionKey(options);
    std::vector<std::string> full_text_columns = IndexColumns(options, full_text_option_key);
    PAIMON_RETURN_NOT_OK(ValidateNoDuplicates(vector_columns, Options::PK_VECTOR_INDEX_COLUMNS));
    PAIMON_RETURN_NOT_OK(ValidateNoDuplicates(btree_columns, Options::PK_BTREE_INDEX_COLUMNS));
    PAIMON_RETURN_NOT_OK(ValidateNoDuplicates(bitmap_columns, Options::PK_BITMAP_INDEX_COLUMNS));
    PAIMON_RETURN_NOT_OK(ValidateNoDuplicates(full_text_columns, full_text_option_key));
    std::set<std::string> indexed_columns;
    PAIMON_RETURN_NOT_OK(ValidateUniqueColumns(vector_columns, &indexed_columns));
    PAIMON_RETURN_NOT_OK(ValidateUniqueColumns(btree_columns, &indexed_columns));
    PAIMON_RETURN_NOT_OK(ValidateUniqueColumns(bitmap_columns, &indexed_columns));
    PAIMON_RETURN_NOT_OK(ValidateUniqueColumns(full_text_columns, &indexed_columns));

    std::vector<PrimaryKeyIndexDefinition> definitions;
    for (const DataField& field : schema.Fields()) {
        const std::string& column = field.Name();
        if (ObjectUtils::Contains(btree_columns, column)) {
            PAIMON_ASSIGN_OR_RAISE(PrimaryKeyIndexDefinition definition,
                                   CreateBTreeDefinition(field, options));
            definitions.push_back(std::move(definition));
        } else if (ObjectUtils::Contains(bitmap_columns, column)) {
            PAIMON_ASSIGN_OR_RAISE(
                IndexOptions definition_options,
                SortedIndexOptions(options, column, kBitmapOptionFamily, kBitmapAlgorithmPrefix));
            definitions.emplace_back(column, field.Id(), kBitmapIndexType,
                                     PrimaryKeyIndexDefinition::Family::BITMAP,
                                     std::move(definition_options));
        } else if (ObjectUtils::Contains(vector_columns, column)) {
            std::string index_type;
            auto type_iter =
                options.find(fmt::format("{}{}.pk-vector.index.type", kFieldScopedPrefix, column));
            if (type_iter != options.end()) {
                index_type = type_iter->second;
            }
            definitions.emplace_back(column, field.Id(), index_type,
                                     PrimaryKeyIndexDefinition::Family::VECTOR,
                                     std::map<std::string, std::string>());
        } else if (ObjectUtils::Contains(full_text_columns, column)) {
            PAIMON_ASSIGN_OR_RAISE(IndexOptions definition_options,
                                   FullTextIndexOptions(options, column));
            definitions.emplace_back(column, field.Id(), kFullTextIndexType,
                                     PrimaryKeyIndexDefinition::Family::FULL_TEXT,
                                     std::move(definition_options));
        }
    }
    return PrimaryKeyIndexDefinitions(std::move(definitions));
}

Result<std::vector<PrimaryKeyIndexDefinition>> PrimaryKeyIndexDefinitions::CreateBTreeDefinitions(
    const TableSchema& schema) {
    const std::map<std::string, std::string>& options = schema.Options();
    std::vector<std::string> btree_columns = IndexColumns(options, Options::PK_BTREE_INDEX_COLUMNS);
    PAIMON_RETURN_NOT_OK(ValidateNoDuplicates(btree_columns, Options::PK_BTREE_INDEX_COLUMNS));
    std::vector<PrimaryKeyIndexDefinition> definitions;
    for (const DataField& field : schema.Fields()) {
        if (ObjectUtils::Contains(btree_columns, field.Name())) {
            PAIMON_ASSIGN_OR_RAISE(PrimaryKeyIndexDefinition definition,
                                   CreateBTreeDefinition(field, options));
            definitions.push_back(std::move(definition));
        }
    }
    return definitions;
}

std::vector<std::string> PrimaryKeyIndexDefinitions::FullTextIndexColumns(
    const std::map<std::string, std::string>& options) {
    return IndexColumns(options, FullTextIndexColumnsOptionKey(options));
}

std::vector<PrimaryKeyIndexDefinition> PrimaryKeyIndexDefinitions::ScalarDefinitions() const {
    return ScalarDefinitions(definitions_);
}

std::vector<PrimaryKeyIndexDefinition> PrimaryKeyIndexDefinitions::ScalarDefinitions(
    const std::vector<PrimaryKeyIndexDefinition>& definitions) {
    std::vector<PrimaryKeyIndexDefinition> scalar_definitions;
    for (const PrimaryKeyIndexDefinition& definition : definitions) {
        if (definition.GetFamily() == PrimaryKeyIndexDefinition::Family::BTREE ||
            definition.GetFamily() == PrimaryKeyIndexDefinition::Family::BITMAP) {
            scalar_definitions.push_back(definition);
        }
    }
    return scalar_definitions;
}

}  // namespace paimon
