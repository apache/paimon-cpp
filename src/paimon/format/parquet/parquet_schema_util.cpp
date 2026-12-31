// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// Adapted from Apache Arrow
// https://github.com/apache/arrow/blob/apache-arrow-17.0.0/cpp/src/parquet/arrow/schema_internal.cc

#include "paimon/format/parquet/parquet_schema_util.h"

#include <string>
#include <utility>
#include <vector>

#include "arrow/array.h"
#include "arrow/result.h"
#include "arrow/status.h"
#include "arrow/type.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/date_time_utils.h"
#include "parquet/arrow/schema.h"
#include "parquet/properties.h"
#include "parquet/schema.h"
#include "parquet/types.h"

using ArrowType = ::arrow::DataType;
using ArrowTypeId = ::arrow::Type;
using ParquetType = parquet::Type;

namespace paimon::parquet {

using ::arrow::Result;
using ::arrow::Status;

Result<std::shared_ptr<ArrowType>> MakeArrowDecimal(const ::parquet::LogicalType& logical_type) {
    const auto& decimal = checked_cast<const ::parquet::DecimalLogicalType&>(logical_type);
    if (decimal.precision() <= ::arrow::Decimal128Type::kMaxPrecision) {
        return ::arrow::Decimal128Type::Make(decimal.precision(), decimal.scale());
    }
    return ::arrow::Decimal256Type::Make(decimal.precision(), decimal.scale());
}

Result<std::shared_ptr<ArrowType>> MakeArrowInt(const ::parquet::LogicalType& logical_type) {
    const auto& integer = checked_cast<const ::parquet::IntLogicalType&>(logical_type);
    switch (integer.bit_width()) {
        case 8:
            return integer.is_signed() ? ::arrow::int8() : ::arrow::uint8();
        case 16:
            return integer.is_signed() ? ::arrow::int16() : ::arrow::uint16();
        case 32:
            return integer.is_signed() ? ::arrow::int32() : ::arrow::uint32();
        default:
            return Status::TypeError(logical_type.ToString(),
                                     " cannot annotate physical type Int32");
    }
}

Result<std::shared_ptr<ArrowType>> MakeArrowInt64(const ::parquet::LogicalType& logical_type) {
    const auto& integer = checked_cast<const ::parquet::IntLogicalType&>(logical_type);
    switch (integer.bit_width()) {
        case 64:
            return integer.is_signed() ? ::arrow::int64() : ::arrow::uint64();
        default:
            return Status::TypeError(logical_type.ToString(),
                                     " cannot annotate physical type Int64");
    }
}

Result<std::shared_ptr<ArrowType>> MakeArrowTime32(const ::parquet::LogicalType& logical_type) {
    const auto& time = checked_cast<const ::parquet::TimeLogicalType&>(logical_type);
    switch (time.time_unit()) {
        case ::parquet::LogicalType::TimeUnit::MILLIS:
            return ::arrow::time32(::arrow::TimeUnit::MILLI);
        default:
            return Status::TypeError(logical_type.ToString(),
                                     " cannot annotate physical type Time32");
    }
}

Result<std::shared_ptr<ArrowType>> MakeArrowTime64(const ::parquet::LogicalType& logical_type) {
    const auto& time = checked_cast<const ::parquet::TimeLogicalType&>(logical_type);
    switch (time.time_unit()) {
        case ::parquet::LogicalType::TimeUnit::MICROS:
            return ::arrow::time64(::arrow::TimeUnit::MICRO);
        case ::parquet::LogicalType::TimeUnit::NANOS:
            return ::arrow::time64(::arrow::TimeUnit::NANO);
        default:
            return Status::TypeError(logical_type.ToString(),
                                     " cannot annotate physical type Time64");
    }
}

Result<std::shared_ptr<ArrowType>> MakeArrowTimestamp(const ::parquet::LogicalType& logical_type) {
    const auto& timestamp = checked_cast<const ::parquet::TimestampLogicalType&>(logical_type);
    const bool utc_normalized = timestamp.is_adjusted_to_utc();
    auto timezone = DateTimeUtils::GetLocalTimezoneName();
    switch (timestamp.time_unit()) {
        case ::parquet::LogicalType::TimeUnit::MILLIS:
            return (utc_normalized ? ::arrow::timestamp(::arrow::TimeUnit::MILLI, timezone)
                                   : ::arrow::timestamp(::arrow::TimeUnit::MILLI));
        case ::parquet::LogicalType::TimeUnit::MICROS:
            return (utc_normalized ? ::arrow::timestamp(::arrow::TimeUnit::MICRO, timezone)
                                   : ::arrow::timestamp(::arrow::TimeUnit::MICRO));
        case ::parquet::LogicalType::TimeUnit::NANOS:
            return (utc_normalized ? ::arrow::timestamp(::arrow::TimeUnit::NANO, timezone)
                                   : ::arrow::timestamp(::arrow::TimeUnit::NANO));
        default:
            return Status::TypeError("Unrecognized time unit in timestamp logical_type: ",
                                     logical_type.ToString());
    }
}

Result<std::shared_ptr<ArrowType>> FromByteArray(const ::parquet::LogicalType& logical_type) {
    switch (logical_type.type()) {
        case ::parquet::LogicalType::Type::STRING:
            return ::arrow::utf8();
        case ::parquet::LogicalType::Type::DECIMAL:
            return MakeArrowDecimal(logical_type);
        case ::parquet::LogicalType::Type::NONE:
        case ::parquet::LogicalType::Type::ENUM:
        case ::parquet::LogicalType::Type::JSON:
        case ::parquet::LogicalType::Type::BSON:
        case ::parquet::LogicalType::Type::GEOMETRY:
        case ::parquet::LogicalType::Type::GEOGRAPHY:
            return ::arrow::binary();
        default:
            return Status::NotImplemented("Unhandled logical logical_type ",
                                          logical_type.ToString(), " for binary array");
    }
}

Result<std::shared_ptr<ArrowType>> FromFLBA(const ::parquet::LogicalType& logical_type,
                                            int32_t physical_length) {
    switch (logical_type.type()) {
        case ::parquet::LogicalType::Type::DECIMAL:
            return MakeArrowDecimal(logical_type);
        case ::parquet::LogicalType::Type::FLOAT16:
            return ::arrow::float16();
        case ::parquet::LogicalType::Type::NONE:
        case ::parquet::LogicalType::Type::INTERVAL:
        case ::parquet::LogicalType::Type::UUID:
            return ::arrow::fixed_size_binary(physical_length);
        default:
            return Status::NotImplemented("Unhandled logical logical_type ",
                                          logical_type.ToString(),
                                          " for fixed-length binary array");
    }
}

::arrow::Result<std::shared_ptr<ArrowType>> FromInt32(const ::parquet::LogicalType& logical_type) {
    switch (logical_type.type()) {
        case ::parquet::LogicalType::Type::INT:
            return MakeArrowInt(logical_type);
        case ::parquet::LogicalType::Type::DATE:
            return ::arrow::date32();
        case ::parquet::LogicalType::Type::TIME:
            return MakeArrowTime32(logical_type);
        case ::parquet::LogicalType::Type::DECIMAL:
            return MakeArrowDecimal(logical_type);
        case ::parquet::LogicalType::Type::NONE:
            return ::arrow::int32();
        default:
            return Status::NotImplemented("Unhandled logical type ", logical_type.ToString(),
                                          " for INT32");
    }
}

Result<std::shared_ptr<ArrowType>> FromInt64(const ::parquet::LogicalType& logical_type) {
    switch (logical_type.type()) {
        case ::parquet::LogicalType::Type::INT:
            return MakeArrowInt64(logical_type);
        case ::parquet::LogicalType::Type::DECIMAL:
            return MakeArrowDecimal(logical_type);
        case ::parquet::LogicalType::Type::TIMESTAMP:
            return MakeArrowTimestamp(logical_type);
        case ::parquet::LogicalType::Type::TIME:
            return MakeArrowTime64(logical_type);
        case ::parquet::LogicalType::Type::NONE:
            return ::arrow::int64();
        default:
            return Status::NotImplemented("Unhandled logical type ", logical_type.ToString(),
                                          " for INT64");
    }
}

Result<std::shared_ptr<ArrowType>> GetArrowType(
    ::parquet::Type::type physical_type, const ::parquet::LogicalType& logical_type,
    int32_t type_length, const ::arrow::TimeUnit::type int96_arrow_time_unit) {
    if (logical_type.is_invalid() || logical_type.is_null()) {
        return ::arrow::null();
    }

    switch (physical_type) {
        case ParquetType::BOOLEAN:
            return ::arrow::boolean();
        case ParquetType::INT32:
            return FromInt32(logical_type);
        case ParquetType::INT64:
            return FromInt64(logical_type);
        case ParquetType::INT96:
            return ::arrow::timestamp(int96_arrow_time_unit);
        case ParquetType::FLOAT:
            return ::arrow::float32();
        case ParquetType::DOUBLE:
            return ::arrow::float64();
        case ParquetType::BYTE_ARRAY:
            return FromByteArray(logical_type);
        case ParquetType::FIXED_LEN_BYTE_ARRAY:
            return FromFLBA(logical_type, type_length);
        default: {
            // PARQUET-1565: This can occur if the file is corrupt
            return Status::IOError("Invalid physical column type: ", TypeToString(physical_type));
        }
    }
}

Result<std::shared_ptr<ArrowType>> GetArrowType(
    const ::parquet::schema::PrimitiveNode& primitive,
    const ::arrow::TimeUnit::type int96_arrow_time_unit) {
    return GetArrowType(primitive.physical_type(), *primitive.logical_type(),
                        primitive.type_length(), int96_arrow_time_unit);
}

namespace {

paimon::Result<::parquet::LogicalType::EdgeInterpolationAlgorithm> ToParquetEdgeAlgorithm(
    const std::string& edges) {
    using Algorithm = ::parquet::LogicalType::EdgeInterpolationAlgorithm;
    if (edges == "spherical") {
        return Algorithm::SPHERICAL;
    } else if (edges == "vincenty") {
        return Algorithm::VINCENTY;
    } else if (edges == "thomas") {
        return Algorithm::THOMAS;
    } else if (edges == "andoyer") {
        return Algorithm::ANDOYER;
    } else if (edges == "karney") {
        return Algorithm::KARNEY;
    }
    return paimon::Status::Invalid("Invalid edge interpolation algorithm: ", edges);
}

std::shared_ptr<const ::parquet::LogicalType> GroupLogicalType(
    const ::parquet::schema::GroupNode& group) {
    const auto& logical = group.logical_type();
    return (!logical || logical->is_none()) ? nullptr : logical;
}

paimon::Result<::parquet::schema::NodePtr> RewriteNodeWithGeospatial(
    const ::arrow::Field& field, const ::parquet::schema::NodePtr& node) {
    if (!GeospatialType::ContainsGeospatial(field)) {
        return node;
    }
    const auto& type = field.type();
    if (type->id() == ::arrow::Type::DICTIONARY) {
        const auto& dict_type = checked_cast<const ::arrow::DictionaryType&>(*type);
        return RewriteNodeWithGeospatial(*field.WithType(dict_type.value_type()), node);
    }
    if (GeospatialType::IsGeospatial(field) && type->id() != ::arrow::Type::BINARY) {
        return GeospatialType::FromField(field).status();
    }
    if (type->id() == ::arrow::Type::STRUCT) {
        if (!node->is_group()) {
            return paimon::Status::Invalid("Expected Parquet group node for struct field ",
                                           field.name());
        }
        const auto& group = checked_cast<const ::parquet::schema::GroupNode&>(*node);
        if (group.field_count() != type->num_fields()) {
            return paimon::Status::Invalid("Parquet struct field count mismatch for field ",
                                           field.name());
        }
        ::parquet::schema::NodeVector children;
        children.reserve(group.field_count());
        for (int32_t i = 0; i < group.field_count(); ++i) {
            PAIMON_ASSIGN_OR_RAISE(::parquet::schema::NodePtr child,
                                   RewriteNodeWithGeospatial(*type->field(i), group.field(i)));
            children.push_back(std::move(child));
        }
        return ::parquet::schema::GroupNode::Make(group.name(), group.repetition(), children,
                                                  GroupLogicalType(group), group.field_id());
    }
    if (type->id() == ::arrow::Type::LIST || type->id() == ::arrow::Type::LARGE_LIST ||
        type->id() == ::arrow::Type::FIXED_SIZE_LIST) {
        if (!node->is_group()) {
            return paimon::Status::Invalid("Expected Parquet group node for list field ",
                                           field.name());
        }
        const auto& list_type = checked_cast<const ::arrow::BaseListType&>(*type);
        const auto& group = checked_cast<const ::parquet::schema::GroupNode&>(*node);
        if (group.field_count() != 1 || !group.field(0)->is_group()) {
            return paimon::Status::Invalid("Unexpected Parquet list layout for field ",
                                           field.name());
        }
        const auto& repeated = checked_cast<const ::parquet::schema::GroupNode&>(*group.field(0));
        if (repeated.field_count() != 1) {
            return paimon::Status::Invalid("Unexpected Parquet list element count for field ",
                                           field.name());
        }
        PAIMON_ASSIGN_OR_RAISE(
            ::parquet::schema::NodePtr element,
            RewriteNodeWithGeospatial(*list_type.value_field(), repeated.field(0)));
        ::parquet::schema::NodePtr new_repeated = ::parquet::schema::GroupNode::Make(
            repeated.name(), repeated.repetition(), {std::move(element)},
            GroupLogicalType(repeated), repeated.field_id());
        return ::parquet::schema::GroupNode::Make(group.name(), group.repetition(),
                                                  {std::move(new_repeated)},
                                                  GroupLogicalType(group), group.field_id());
    }
    if (type->id() == ::arrow::Type::MAP) {
        if (!node->is_group()) {
            return paimon::Status::Invalid("Expected Parquet group node for map field ",
                                           field.name());
        }
        const auto& map_type = checked_cast<const ::arrow::MapType&>(*type);
        const auto& group = checked_cast<const ::parquet::schema::GroupNode&>(*node);
        if (group.field_count() != 1 || !group.field(0)->is_group()) {
            return paimon::Status::Invalid("Unexpected Parquet map layout for field ",
                                           field.name());
        }
        const auto& kv_group = checked_cast<const ::parquet::schema::GroupNode&>(*group.field(0));
        if (kv_group.field_count() != 2) {
            return paimon::Status::Invalid("Unexpected Parquet map entry count for field ",
                                           field.name());
        }
        PAIMON_ASSIGN_OR_RAISE(::parquet::schema::NodePtr key_node,
                               RewriteNodeWithGeospatial(*map_type.key_field(), kv_group.field(0)));
        PAIMON_ASSIGN_OR_RAISE(
            ::parquet::schema::NodePtr value_node,
            RewriteNodeWithGeospatial(*map_type.item_field(), kv_group.field(1)));
        ::parquet::schema::NodePtr new_kv = ::parquet::schema::GroupNode::Make(
            kv_group.name(), kv_group.repetition(), {std::move(key_node), std::move(value_node)},
            GroupLogicalType(kv_group), kv_group.field_id());
        return ::parquet::schema::GroupNode::Make(group.name(), group.repetition(),
                                                  {std::move(new_kv)}, GroupLogicalType(group),
                                                  group.field_id());
    }
    PAIMON_ASSIGN_OR_RAISE(GeospatialType geo, GeospatialType::FromField(field));
    if (!node->is_primitive()) {
        return paimon::Status::Invalid("Expected Parquet primitive node for geospatial field ",
                                       field.name());
    }
    const auto& primitive = checked_cast<const ::parquet::schema::PrimitiveNode&>(*node);
    std::shared_ptr<const ::parquet::LogicalType> logical_type;
    if (geo.Type() == FieldType::GEOMETRY) {
        logical_type = ::parquet::LogicalType::Geometry(geo.Crs());
    } else {
        PAIMON_ASSIGN_OR_RAISE(::parquet::LogicalType::EdgeInterpolationAlgorithm algorithm,
                               ToParquetEdgeAlgorithm(geo.Edges()));
        logical_type = ::parquet::LogicalType::Geography(geo.Crs(), algorithm);
    }
    return ::parquet::schema::PrimitiveNode::Make(primitive.name(), primitive.repetition(),
                                                  std::move(logical_type),
                                                  ::parquet::Type::BYTE_ARRAY,
                                                  /*primitive_length=*/-1, primitive.field_id());
}

paimon::Result<std::shared_ptr<::arrow::Field>> RestoreLeafGeospatialMetadata(
    const std::shared_ptr<::arrow::Field>& field, const ::parquet::LogicalType& logical_type) {
    if (field->type()->id() == ::arrow::Type::EXTENSION ||
        (!logical_type.is_geometry() && !logical_type.is_geography())) {
        return field;
    }
    std::shared_ptr<::arrow::Field> geo_field;
    if (logical_type.is_geometry()) {
        std::string crs = checked_cast<const ::parquet::GeometryLogicalType&>(logical_type).crs();
        if (crs.empty()) {
            crs = GeospatialType::kDefaultCrs;
        }
        PAIMON_ASSIGN_OR_RAISE(
            geo_field, GeospatialType::GeometryField(field->name(), crs, field->nullable()));
    } else {
        const auto& geography = checked_cast<const ::parquet::GeographyLogicalType&>(logical_type);
        std::string crs = geography.crs();
        if (crs.empty()) {
            crs = GeospatialType::kDefaultCrs;
        }
        std::string edges(geography.algorithm_name());
        PAIMON_ASSIGN_OR_RAISE(geo_field, GeospatialType::GeographyField(field->name(), crs, edges,
                                                                         field->nullable()));
    }
    return field->WithMergedMetadata(geo_field->metadata());
}

paimon::Result<std::shared_ptr<::arrow::Field>> RestoreFieldGeospatialMetadata(
    const std::shared_ptr<::arrow::Field>& field, const ::parquet::SchemaDescriptor& parquet_schema,
    int32_t* column_index) {
    const auto& type = field->type();
    if (type->id() == ::arrow::Type::STRUCT) {
        const auto& struct_type = checked_cast<const ::arrow::StructType&>(*type);
        ::arrow::FieldVector children;
        children.reserve(struct_type.num_fields());
        for (const auto& child : struct_type.fields()) {
            PAIMON_ASSIGN_OR_RAISE(
                std::shared_ptr<::arrow::Field> restored,
                RestoreFieldGeospatialMetadata(child, parquet_schema, column_index));
            children.push_back(std::move(restored));
        }
        return field->WithType(::arrow::struct_(std::move(children)));
    }
    if (type->id() == ::arrow::Type::LIST || type->id() == ::arrow::Type::LARGE_LIST) {
        const auto& list_type = checked_cast<const ::arrow::BaseListType&>(*type);
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<::arrow::Field> restored,
            RestoreFieldGeospatialMetadata(list_type.value_field(), parquet_schema, column_index));
        return field->WithType(type->id() == ::arrow::Type::LIST
                                   ? ::arrow::list(std::move(restored))
                                   : ::arrow::large_list(std::move(restored)));
    }
    if (type->id() == ::arrow::Type::FIXED_SIZE_LIST) {
        const auto& list_type = checked_cast<const ::arrow::FixedSizeListType&>(*type);
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<::arrow::Field> restored,
            RestoreFieldGeospatialMetadata(list_type.value_field(), parquet_schema, column_index));
        return field->WithType(
            ::arrow::fixed_size_list(std::move(restored), list_type.list_size()));
    }
    if (type->id() == ::arrow::Type::MAP) {
        const auto& map_type = checked_cast<const ::arrow::MapType&>(*type);
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<::arrow::Field> restored_key,
            RestoreFieldGeospatialMetadata(map_type.key_field(), parquet_schema, column_index));
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<::arrow::Field> restored_item,
            RestoreFieldGeospatialMetadata(map_type.item_field(), parquet_schema, column_index));
        return field->WithType(std::make_shared<::arrow::MapType>(
            std::move(restored_key), std::move(restored_item), map_type.keys_sorted()));
    }
    if (*column_index >= parquet_schema.num_columns()) {
        return paimon::Status::Invalid("Parquet column index out of range for field ",
                                       field->name());
    }
    const auto& logical_type = *parquet_schema.Column((*column_index)++)->logical_type();
    return RestoreLeafGeospatialMetadata(field, logical_type);
}

paimon::Result<std::shared_ptr<::arrow::Field>> RestoreArrayDataGeospatialMetadata(
    const std::shared_ptr<::arrow::Field>& field, const std::shared_ptr<::arrow::ArrayData>& data,
    const ::parquet::SchemaDescriptor& parquet_schema, const std::vector<int32_t>& column_indices,
    size_t* leaf_pos, std::shared_ptr<::arrow::ArrayData>* out_data) {
    const auto& type = field->type();
    if (type->id() == ::arrow::Type::STRUCT) {
        const auto& struct_type = checked_cast<const ::arrow::StructType&>(*type);
        auto copy = data->Copy();
        ::arrow::FieldVector children;
        children.reserve(struct_type.num_fields());
        for (int32_t i = 0; i < struct_type.num_fields(); ++i) {
            std::shared_ptr<::arrow::ArrayData> child_data;
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<::arrow::Field> restored_child,
                                   RestoreArrayDataGeospatialMetadata(
                                       struct_type.field(i), copy->child_data[i], parquet_schema,
                                       column_indices, leaf_pos, &child_data));
            copy->child_data[i] = std::move(child_data);
            children.push_back(std::move(restored_child));
        }
        auto new_type = ::arrow::struct_(std::move(children));
        copy->type = new_type;
        *out_data = std::move(copy);
        return field->WithType(std::move(new_type));
    }
    if (type->id() == ::arrow::Type::LIST || type->id() == ::arrow::Type::LARGE_LIST ||
        type->id() == ::arrow::Type::FIXED_SIZE_LIST) {
        const auto& list_type = checked_cast<const ::arrow::BaseListType&>(*type);
        auto copy = data->Copy();
        std::shared_ptr<::arrow::ArrayData> child_data;
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<::arrow::Field> restored_value,
                               RestoreArrayDataGeospatialMetadata(
                                   list_type.value_field(), copy->child_data[0], parquet_schema,
                                   column_indices, leaf_pos, &child_data));
        copy->child_data[0] = std::move(child_data);
        std::shared_ptr<::arrow::DataType> new_type;
        if (type->id() == ::arrow::Type::LIST) {
            new_type = ::arrow::list(std::move(restored_value));
        } else if (type->id() == ::arrow::Type::LARGE_LIST) {
            new_type = ::arrow::large_list(std::move(restored_value));
        } else {
            const auto& fixed = checked_cast<const ::arrow::FixedSizeListType&>(*type);
            new_type = ::arrow::fixed_size_list(std::move(restored_value), fixed.list_size());
        }
        copy->type = new_type;
        *out_data = std::move(copy);
        return field->WithType(std::move(new_type));
    }
    if (type->id() == ::arrow::Type::MAP) {
        const auto& map_type = checked_cast<const ::arrow::MapType&>(*type);
        auto copy = data->Copy();
        auto entries = copy->child_data[0]->Copy();
        std::shared_ptr<::arrow::ArrayData> key_data;
        std::shared_ptr<::arrow::ArrayData> item_data;
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<::arrow::Field> restored_key,
                               RestoreArrayDataGeospatialMetadata(
                                   map_type.key_field(), entries->child_data[0], parquet_schema,
                                   column_indices, leaf_pos, &key_data));
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<::arrow::Field> restored_item,
                               RestoreArrayDataGeospatialMetadata(
                                   map_type.item_field(), entries->child_data[1], parquet_schema,
                                   column_indices, leaf_pos, &item_data));
        auto new_map_type = std::make_shared<::arrow::MapType>(
            std::move(restored_key), std::move(restored_item), map_type.keys_sorted());
        entries->child_data[0] = std::move(key_data);
        entries->child_data[1] = std::move(item_data);
        entries->type = new_map_type->value_type();
        copy->child_data[0] = std::move(entries);
        copy->type = new_map_type;
        *out_data = std::move(copy);
        return field->WithType(std::move(new_map_type));
    }
    if (*leaf_pos >= column_indices.size()) {
        return paimon::Status::Invalid("Projected Parquet column index out of range for field ",
                                       field->name());
    }
    int32_t col_idx = column_indices[(*leaf_pos)++];
    if (col_idx < 0 || col_idx >= parquet_schema.num_columns()) {
        return paimon::Status::Invalid("Parquet column index out of range for field ",
                                       field->name());
    }
    *out_data = data;
    return RestoreLeafGeospatialMetadata(field, *parquet_schema.Column(col_idx)->logical_type());
}

}  // namespace

paimon::Result<std::shared_ptr<::parquet::SchemaDescriptor>> ToParquetSchemaWithGeospatial(
    const ::arrow::Schema& schema, const ::parquet::WriterProperties& properties,
    const ::parquet::ArrowWriterProperties& arrow_properties) {
    std::shared_ptr<::parquet::SchemaDescriptor> parquet_schema;
    PAIMON_RETURN_NOT_OK_FROM_ARROW(
        ::parquet::arrow::ToParquetSchema(&schema, properties, arrow_properties, &parquet_schema));
    if (!GeospatialType::ContainsGeospatial(schema.fields())) {
        return parquet_schema;
    }
    const auto& root = *parquet_schema->group_node();
    if (root.field_count() != schema.num_fields()) {
        return paimon::Status::Invalid("Parquet root schema field count mismatch");
    }
    ::parquet::schema::NodeVector children;
    children.reserve(root.field_count());
    for (int32_t i = 0; i < root.field_count(); ++i) {
        PAIMON_ASSIGN_OR_RAISE(::parquet::schema::NodePtr child,
                               RewriteNodeWithGeospatial(*schema.field(i), root.field(i)));
        children.push_back(std::move(child));
    }
    ::parquet::schema::NodePtr new_root = ::parquet::schema::GroupNode::Make(
        root.name(), root.repetition(), children, GroupLogicalType(root), root.field_id());
    auto rewritten = std::make_shared<::parquet::SchemaDescriptor>();
    rewritten->Init(std::move(new_root));
    return rewritten;
}

paimon::Result<std::shared_ptr<::arrow::Schema>> RestoreGeospatialMetadata(
    const std::shared_ptr<::arrow::Schema>& schema,
    const ::parquet::SchemaDescriptor& parquet_schema) {
    bool has_geospatial = false;
    for (int32_t i = 0; i < parquet_schema.num_columns(); ++i) {
        const auto& logical_type = parquet_schema.Column(i)->logical_type();
        if (logical_type->is_geometry() || logical_type->is_geography()) {
            has_geospatial = true;
            break;
        }
    }
    if (!has_geospatial) {
        return schema;
    }
    ::arrow::FieldVector fields;
    fields.reserve(schema->num_fields());
    int32_t column_index = 0;
    for (const auto& field : schema->fields()) {
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<::arrow::Field> restored,
            RestoreFieldGeospatialMetadata(field, parquet_schema, &column_index));
        fields.push_back(std::move(restored));
    }
    return ::arrow::schema(std::move(fields), schema->metadata());
}

// Restores geoarrow.wkb metadata onto a batch read from Parquet. `column_indices` must list
// the projected physical Parquet leaf columns in the exact depth-first leaf order of `array`
// (nested STRUCT children appear in file order).
paimon::Result<std::shared_ptr<::arrow::Array>> RestoreArrayGeospatialMetadata(
    const std::shared_ptr<::arrow::Array>& array, const ::parquet::SchemaDescriptor& parquet_schema,
    const std::vector<int32_t>& column_indices) {
    bool has_geospatial = false;
    for (int32_t col_idx : column_indices) {
        if (col_idx >= 0 && col_idx < parquet_schema.num_columns()) {
            const auto& logical_type = parquet_schema.Column(col_idx)->logical_type();
            if (logical_type->is_geometry() || logical_type->is_geography()) {
                has_geospatial = true;
                break;
            }
        }
    }
    if (!has_geospatial) {
        return array;
    }
    size_t leaf_pos = 0;
    std::shared_ptr<::arrow::ArrayData> restored_data;
    PAIMON_RETURN_NOT_OK(RestoreArrayDataGeospatialMetadata(
        ::arrow::field("", array->type()), array->data(), parquet_schema, column_indices, &leaf_pos,
        &restored_data));
    return ::arrow::MakeArray(std::move(restored_data));
}

}  // namespace paimon::parquet
