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
// https://github.com/apache/arrow/blob/apache-arrow-17.0.0/cpp/src/parquet/arrow/schema_internal.h

#pragma once

#include <cstdint>
#include <memory>
#include <vector>

#include "arrow/result.h"
#include "arrow/type_fwd.h"
#include "paimon/result.h"
#include "parquet/schema.h"
#include "parquet/types.h"

namespace parquet {
class ArrowWriterProperties;
class WriterProperties;
namespace schema {
class PrimitiveNode;
}  // namespace schema
}  // namespace parquet

namespace arrow {
class Array;
class DataType;
class Schema;
}  // namespace arrow

namespace paimon::parquet {

::arrow::Result<std::shared_ptr<::arrow::DataType>> FromByteArray(
    const ::parquet::LogicalType& logical_type);
::arrow::Result<std::shared_ptr<::arrow::DataType>> FromFLBA(
    const ::parquet::LogicalType& logical_type, int32_t physical_length);
::arrow::Result<std::shared_ptr<::arrow::DataType>> FromInt32(
    const ::parquet::LogicalType& logical_type);
::arrow::Result<std::shared_ptr<::arrow::DataType>> FromInt64(
    const ::parquet::LogicalType& logical_type);

::arrow::Result<std::shared_ptr<::arrow::DataType>> GetArrowType(
    ::parquet::Type::type physical_type, const ::parquet::LogicalType& logical_type,
    int32_t type_length, ::arrow::TimeUnit::type int96_arrow_time_unit = ::arrow::TimeUnit::NANO);

::arrow::Result<std::shared_ptr<::arrow::DataType>> GetArrowType(
    const ::parquet::schema::PrimitiveNode& primitive,
    ::arrow::TimeUnit::type int96_arrow_time_unit = ::arrow::TimeUnit::NANO);

Result<std::shared_ptr<::parquet::SchemaDescriptor>> ToParquetSchemaWithGeospatial(
    const ::arrow::Schema& schema, const ::parquet::WriterProperties& properties,
    const ::parquet::ArrowWriterProperties& arrow_properties);

Result<std::shared_ptr<::arrow::Schema>> RestoreGeospatialMetadata(
    const std::shared_ptr<::arrow::Schema>& schema,
    const ::parquet::SchemaDescriptor& parquet_schema);

Result<std::shared_ptr<::arrow::Array>> RestoreArrayGeospatialMetadata(
    const std::shared_ptr<::arrow::Array>& array, const ::parquet::SchemaDescriptor& parquet_schema,
    const std::vector<int32_t>& column_indices);

}  // namespace paimon::parquet
