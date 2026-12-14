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

#include "paimon/format/nimble/nimble_schema.h"

#include <algorithm>

#include "arrow/api.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/core/schema/arrow_schema_validator.h"
#include "paimon/status.h"

namespace paimon::nimble {

namespace {

constexpr int32_t kMaxSchemaDepth = 128;
/// Largest decimal precision stored, as short decimals, in an int64 unscaled value.
constexpr int32_t kMaxDecimalPrecision = 18;

class TreeParser {
 public:
    explicit TreeParser(const std::vector<SchemaNodeInfo>& nodes) : nodes_(nodes) {}

    Result<std::unique_ptr<SchemaNode>> Parse() {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> root, ParseNode(0));
        if (index_ != nodes_.size()) {
            return Status::Invalid("corrupt Nimble schema: ", nodes_.size() - index_,
                                   " trailing schema nodes");
        }
        if (root->kind != Kind::kRow) {
            return Status::Invalid("corrupt Nimble schema: the root node is not a row");
        }
        return root;
    }

 private:
    Result<const SchemaNodeInfo*> Next() {
        if (index_ >= nodes_.size()) {
            return Status::Invalid("corrupt Nimble schema: missing schema nodes");
        }
        return &nodes_[index_++];
    }

    /// Consumes a synthetic scalar node, such as the nanos of a timestamp, returning its offset.
    Result<uint32_t> NextScalarOffset() {
        PAIMON_ASSIGN_OR_RAISE(const SchemaNodeInfo* info, Next());
        if (!IsScalarKind(info->kind)) {
            return Status::Invalid("corrupt Nimble schema: expected a scalar stream node");
        }
        return info->offset;
    }

    Result<std::unique_ptr<SchemaNode>> ParseNode(int32_t depth) {
        if (depth > kMaxSchemaDepth) {
            return Status::Invalid("corrupt Nimble schema: nesting is too deep");
        }
        PAIMON_ASSIGN_OR_RAISE(const SchemaNodeInfo* info, Next());
        auto node = std::make_unique<SchemaNode>();
        node->kind = info->kind;
        node->name = info->name.value_or("");
        node->offset = info->offset;
        const Kind kind = info->kind;
        if (IsScalarKind(kind)) {
            return node;
        }
        switch (kind) {
            case Kind::kTimestampMicroNano: {
                PAIMON_ASSIGN_OR_RAISE(node->nanos_offset, NextScalarOffset());
                return node;
            }
            case Kind::kRow: {
                for (uint32_t i = 0; i < info->children; ++i) {
                    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> child, ParseNode(depth + 1));
                    node->children.push_back(std::move(child));
                }
                return node;
            }
            case Kind::kArray: {
                PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> element, ParseNode(depth + 1));
                node->children.push_back(std::move(element));
                return node;
            }
            case Kind::kMap: {
                for (int32_t i = 0; i < 2; ++i) {
                    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> child, ParseNode(depth + 1));
                    node->children.push_back(std::move(child));
                }
                return node;
            }
            case Kind::kArrayWithOffsets:
            case Kind::kSlidingWindowArray: {
                node->supported = false;
                PAIMON_RETURN_NOT_OK(NextScalarOffset().status());
                PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> element, ParseNode(depth + 1));
                node->children.push_back(std::move(element));
                return node;
            }
            case Kind::kSlidingWindowMap: {
                node->supported = false;
                PAIMON_RETURN_NOT_OK(NextScalarOffset().status());
                for (int32_t i = 0; i < 2; ++i) {
                    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> child, ParseNode(depth + 1));
                    node->children.push_back(std::move(child));
                }
                return node;
            }
            default:
                break;
        }
        if (IsFlatMapKind(kind)) {
            node->supported = false;
            for (uint32_t i = 0; i < info->children; ++i) {
                PAIMON_RETURN_NOT_OK(NextScalarOffset().status());  // in-map flags
                PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> value, ParseNode(depth + 1));
                node->children.push_back(std::move(value));
            }
            return node;
        }
        if (IsHybridFlatMapKind(kind)) {
            node->supported = false;
            for (uint32_t i = 0; i < info->children; ++i) {
                PAIMON_RETURN_NOT_OK(NextScalarOffset().status());  // key presence
                PAIMON_RETURN_NOT_OK(NextScalarOffset().status());  // in-map flags
                PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> value, ParseNode(depth + 1));
                node->children.push_back(std::move(value));
            }
            return node;
        }
        return Status::NotImplemented("unknown Nimble schema node kind ",
                                      static_cast<int32_t>(kind));
    }

    const std::vector<SchemaNodeInfo>& nodes_;
    size_t index_ = 0;
};

void Flatten(const SchemaNode& node, std::vector<SchemaNodeInfo>* nodes, bool named) {
    SchemaNodeInfo info;
    info.kind = node.kind;
    info.offset = node.offset;
    if (named) {
        info.name = node.name;
    }
    if (node.kind == Kind::kRow) {
        info.children = static_cast<uint32_t>(node.children.size());
    }
    nodes->push_back(std::move(info));
    switch (node.kind) {
        case Kind::kTimestampMicroNano: {
            SchemaNodeInfo nanos;
            nanos.kind = Kind::kUint16;
            nanos.offset = node.nanos_offset;
            nodes->push_back(std::move(nanos));
            break;
        }
        case Kind::kRow:
            for (const auto& child : node.children) {
                Flatten(*child, nodes, /*named=*/true);
            }
            break;
        case Kind::kArray:
        case Kind::kMap:
            for (const auto& child : node.children) {
                Flatten(*child, nodes, /*named=*/false);
            }
            break;
        default:
            break;
    }
}

class TreeBuilder {
 public:
    Result<std::unique_ptr<SchemaNode>> BuildRoot(const arrow::Schema& schema) {
        auto root = std::make_unique<SchemaNode>();
        root->kind = Kind::kRow;
        root->offset = next_offset_++;
        for (const auto& field : schema.fields()) {
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> child, Build(*field, field->name()));
            root->children.push_back(std::move(child));
        }
        return root;
    }

 private:
    Result<std::unique_ptr<SchemaNode>> Build(const arrow::Field& field, const std::string& path) {
        const std::shared_ptr<arrow::DataType>& type = field.type();
        auto node = std::make_unique<SchemaNode>();
        node->name = field.name();
        switch (type->id()) {
            case arrow::Type::BOOL:
                return Scalar(std::move(node), Kind::kBool);
            case arrow::Type::INT8:
                return Scalar(std::move(node), Kind::kInt8);
            case arrow::Type::INT16:
                return Scalar(std::move(node), Kind::kInt16);
            case arrow::Type::INT32:
            case arrow::Type::DATE32:
            case arrow::Type::TIME32:
                return Scalar(std::move(node), Kind::kInt32);
            case arrow::Type::INT64:
            case arrow::Type::TIME64:
                return Scalar(std::move(node), Kind::kInt64);
            case arrow::Type::FLOAT:
                return Scalar(std::move(node), Kind::kFloat);
            case arrow::Type::DOUBLE:
                return Scalar(std::move(node), Kind::kDouble);
            case arrow::Type::STRING:
                return Scalar(std::move(node), Kind::kString);
            case arrow::Type::BINARY:
                return Scalar(std::move(node), Kind::kBinary);
            case arrow::Type::DECIMAL128: {
                const auto& decimal = checked_cast<const arrow::Decimal128Type&>(*type);
                if (decimal.precision() > kMaxDecimalPrecision) {
                    return Status::NotImplemented(
                        "Nimble file format stores DECIMAL as short decimals, with "
                        "precision up to ",
                        kMaxDecimalPrecision, ", but field '", path, "' is ", type->ToString());
                }
                return Scalar(std::move(node), Kind::kInt64);
            }
            case arrow::Type::TIMESTAMP:
                node->kind = Kind::kTimestampMicroNano;
                node->offset = next_offset_++;
                node->nanos_offset = next_offset_++;
                return node;
            case arrow::Type::STRUCT: {
                node->kind = Kind::kRow;
                node->offset = next_offset_++;
                for (const auto& child : type->fields()) {
                    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> child_node,
                                           Build(*child, path + "." + child->name()));
                    node->children.push_back(std::move(child_node));
                }
                return node;
            }
            case arrow::Type::LIST: {
                node->kind = Kind::kArray;
                node->offset = next_offset_++;
                PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> element,
                                       Build(*type->field(0), path + ".element"));
                node->children.push_back(std::move(element));
                return node;
            }
            case arrow::Type::MAP: {
                const auto& map_type = checked_cast<const arrow::MapType&>(*type);
                node->kind = Kind::kMap;
                node->offset = next_offset_++;
                PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> key,
                                       Build(*map_type.key_field(), path + ".key"));
                PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> value,
                                       Build(*map_type.item_field(), path + ".value"));
                node->children.push_back(std::move(key));
                node->children.push_back(std::move(value));
                return node;
            }
            default:
                return Status::NotImplemented("Nimble file format does not support type ",
                                              type->ToString(), " of field '", path, "'");
        }
    }

    std::unique_ptr<SchemaNode> Scalar(std::unique_ptr<SchemaNode> node, Kind kind) {
        node->kind = kind;
        node->offset = next_offset_++;
        return node;
    }

    uint32_t next_offset_ = 0;
};

uint32_t MaxOffset(const SchemaNode& node) {
    uint32_t result = std::max(node.offset, node.nanos_offset);
    for (const auto& child : node.children) {
        result = std::max(result, MaxOffset(*child));
    }
    return result;
}

Result<std::shared_ptr<arrow::DataType>> InferType(const SchemaNode& node) {
    switch (node.kind) {
        case Kind::kBool:
            return arrow::boolean();
        case Kind::kInt8:
            return arrow::int8();
        case Kind::kUint8:
            return arrow::uint8();
        case Kind::kInt16:
            return arrow::int16();
        case Kind::kUint16:
            return arrow::uint16();
        case Kind::kInt32:
            return arrow::int32();
        case Kind::kUint32:
            return arrow::uint32();
        case Kind::kInt64:
            return arrow::int64();
        case Kind::kUint64:
            return arrow::uint64();
        case Kind::kFloat:
            return arrow::float32();
        case Kind::kDouble:
            return arrow::float64();
        case Kind::kString:
            return arrow::utf8();
        case Kind::kBinary:
            return arrow::binary();
        case Kind::kTimestampMicroNano:
            return arrow::timestamp(arrow::TimeUnit::NANO);
        case Kind::kRow: {
            arrow::FieldVector fields;
            for (const auto& child : node.children) {
                PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> type, InferType(*child));
                fields.push_back(arrow::field(child->name, type));
            }
            return arrow::struct_(fields);
        }
        case Kind::kArray: {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> element,
                                   InferType(*node.children[0]));
            return arrow::list(arrow::field("item", element));
        }
        case Kind::kMap: {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> key,
                                   InferType(*node.children[0]));
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> value,
                                   InferType(*node.children[1]));
            return std::static_pointer_cast<arrow::DataType>(std::make_shared<arrow::MapType>(
                arrow::field("key", key, /*nullable=*/false), arrow::field("value", value)));
        }
        default:
            return Status::NotImplemented("Nimble schema node kind ",
                                          static_cast<int32_t>(node.kind), " of field '", node.name,
                                          "' is not supported");
    }
}

bool KindStoresType(Kind kind, const arrow::DataType& type) {
    switch (type.id()) {
        case arrow::Type::BOOL:
            return kind == Kind::kBool;
        case arrow::Type::INT8:
            return kind == Kind::kInt8;
        case arrow::Type::UINT8:
            return kind == Kind::kUint8;
        case arrow::Type::INT16:
            return kind == Kind::kInt16;
        case arrow::Type::UINT16:
            return kind == Kind::kUint16;
        case arrow::Type::INT32:
        case arrow::Type::DATE32:
        case arrow::Type::TIME32:
            return kind == Kind::kInt32;
        case arrow::Type::UINT32:
            return kind == Kind::kUint32;
        case arrow::Type::INT64:
        case arrow::Type::TIME64:
        case arrow::Type::DECIMAL128:
            return kind == Kind::kInt64;
        case arrow::Type::UINT64:
            return kind == Kind::kUint64;
        case arrow::Type::FLOAT:
            return kind == Kind::kFloat;
        case arrow::Type::DOUBLE:
            return kind == Kind::kDouble;
        case arrow::Type::STRING:
        case arrow::Type::BINARY:
            return kind == Kind::kString || kind == Kind::kBinary;
        case arrow::Type::TIMESTAMP:
            return kind == Kind::kTimestampMicroNano;
        case arrow::Type::STRUCT:
            return kind == Kind::kRow;
        case arrow::Type::LIST:
            return kind == Kind::kArray;
        case arrow::Type::MAP:
            return kind == Kind::kMap;
        default:
            return false;
    }
}

}  // namespace

Result<std::unique_ptr<SchemaNode>> ParseSchemaTree(const std::vector<SchemaNodeInfo>& nodes) {
    return TreeParser(nodes).Parse();
}

std::vector<SchemaNodeInfo> FlattenSchemaTree(const SchemaNode& root) {
    std::vector<SchemaNodeInfo> nodes;
    Flatten(root, &nodes, /*named=*/false);
    return nodes;
}

Result<std::unique_ptr<SchemaNode>> BuildSchemaTree(const arrow::Schema& schema) {
    // The reader matches the stored Arrow schema to the Nimble fields by name at every level, so
    // a row repeating a field name would make a file the reader refuses to open.
    Status status = ArrowSchemaValidator::ValidateNoRedundantFields(schema.fields());
    if (!status.ok()) {
        return status.WithMessage(
            "Nimble file format matches fields by name and cannot write duplicate field names: ",
            status.message());
    }
    return TreeBuilder().BuildRoot(schema);
}

uint32_t StreamCount(const SchemaNode& root) {
    return MaxOffset(root) + 1;
}

Result<std::shared_ptr<arrow::Schema>> InferArrowSchema(const SchemaNode& root) {
    arrow::FieldVector fields;
    for (const auto& child : root.children) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> type, InferType(*child));
        fields.push_back(arrow::field(child->name, type));
    }
    return arrow::schema(fields);
}

Result<std::shared_ptr<arrow::DataType>> AlignArrowType(
    const std::shared_ptr<arrow::DataType>& type, const SchemaNode& node) {
    switch (type->id()) {
        case arrow::Type::STRUCT: {
            if (node.kind != Kind::kRow ||
                static_cast<size_t>(type->num_fields()) != node.children.size()) {
                return type;
            }
            const auto& struct_type = checked_cast<const arrow::StructType&>(*type);
            const bool named = std::all_of(node.children.begin(), node.children.end(),
                                           [](const auto& child) { return !child->name.empty(); });
            arrow::FieldVector fields;
            fields.reserve(node.children.size());
            for (size_t i = 0; i < node.children.size(); ++i) {
                const SchemaNode& child = *node.children[i];
                // GetFieldIndex() is -1 for a missing name and for a name the struct repeats.
                const int32_t index =
                    named ? struct_type.GetFieldIndex(child.name) : static_cast<int32_t>(i);
                if (index < 0) {
                    return Status::Invalid("Nimble row '", node.name, "' has field '", child.name,
                                           "', which its Arrow type ", type->ToString(),
                                           " does not have exactly once");
                }
                const std::shared_ptr<arrow::Field>& field = struct_type.field(index);
                PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> child_type,
                                       AlignArrowType(field->type(), child));
                fields.push_back(field->WithType(child_type));
            }
            return arrow::struct_(fields);
        }
        case arrow::Type::LIST: {
            if (node.children.size() != 1) {
                return type;
            }
            const auto& list_type = checked_cast<const arrow::ListType&>(*type);
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> value_type,
                                   AlignArrowType(list_type.value_type(), *node.children[0]));
            return arrow::list(list_type.value_field()->WithType(value_type));
        }
        case arrow::Type::MAP: {
            if (node.children.size() != 2) {
                return type;
            }
            const auto& map_type = checked_cast<const arrow::MapType&>(*type);
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> key_type,
                                   AlignArrowType(map_type.key_type(), *node.children[0]));
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> item_type,
                                   AlignArrowType(map_type.item_type(), *node.children[1]));
            return std::make_shared<arrow::MapType>(map_type.key_field()->WithType(key_type),
                                                    map_type.item_field()->WithType(item_type),
                                                    map_type.keys_sorted());
        }
        default:
            return type;
    }
}

Result<std::shared_ptr<arrow::Schema>> AlignArrowSchema(const arrow::Schema& schema,
                                                        const SchemaNode& root) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> aligned,
                           AlignArrowType(arrow::struct_(schema.fields()), root));
    return arrow::schema(aligned->fields(), schema.metadata());
}

Status CheckArrowType(const std::shared_ptr<arrow::DataType>& type, const SchemaNode& node) {
    if (!node.supported) {
        return Status::NotImplemented("Nimble schema node kind ", static_cast<int32_t>(node.kind),
                                      " of field '", node.name, "' is not supported");
    }
    if (!KindStoresType(node.kind, *type)) {
        return Status::Invalid("Nimble field '", node.name, "' of kind ",
                               static_cast<int32_t>(node.kind), " cannot be read as ",
                               type->ToString());
    }
    switch (type->id()) {
        case arrow::Type::DECIMAL128: {
            const auto& decimal = checked_cast<const arrow::Decimal128Type&>(*type);
            if (decimal.precision() > kMaxDecimalPrecision) {
                return Status::Invalid("Nimble field '", node.name, "' cannot be read as ",
                                       type->ToString());
            }
            return Status::OK();
        }
        case arrow::Type::STRUCT:
            if (static_cast<size_t>(type->num_fields()) != node.children.size()) {
                return Status::Invalid("Nimble row '", node.name, "' has ", node.children.size(),
                                       " fields, but its type has ", type->num_fields());
            }
            for (int32_t i = 0; i < type->num_fields(); ++i) {
                PAIMON_RETURN_NOT_OK(CheckArrowType(type->field(i)->type(), *node.children[i]));
            }
            return Status::OK();
        case arrow::Type::LIST:
            return CheckArrowType(type->field(0)->type(), *node.children[0]);
        case arrow::Type::MAP: {
            const auto& map_type = checked_cast<const arrow::MapType&>(*type);
            PAIMON_RETURN_NOT_OK(CheckArrowType(map_type.key_type(), *node.children[0]));
            return CheckArrowType(map_type.item_type(), *node.children[1]);
        }
        default:
            return Status::OK();
    }
}

}  // namespace paimon::nimble
