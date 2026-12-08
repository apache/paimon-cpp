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

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "paimon/format/nimble/nimble_metadata.h"
#include "paimon/format/nimble/nimble_types.h"
#include "paimon/result.h"

namespace arrow {
class DataType;
class Field;
class Schema;
}  // namespace arrow

namespace paimon::nimble {

/// A node of the Nimble schema tree, with the streams that store it.
///
/// - Scalar: one value stream (`offset`).
/// - TimestampMicroNano: an int64 microsecond stream (`offset`) and a uint16 stream of the
///   nanoseconds within each microsecond (`nanos_offset`), present for non-null rows only.
/// - Row: a bool nulls stream (`offset`), absent when no row is null; `children` are the fields,
///   holding values for the non-null rows only.
/// - Array and Map: a uint32 lengths stream (`offset`); `children` are the element, or the key
///   and value, holding the entries of the non-null rows.
/// Other kinds (flat maps, arrays with offsets and sliding-window layouts) are parsed so the
/// rest of the file stays readable, but are marked unsupported.
struct SchemaNode {
    Kind kind = Kind::kRow;
    std::string name;
    /// The id of the node's stream, which the Nimble schema calls its offset; not a file
    /// offset.
    uint32_t offset = 0;
    /// The id of the nanoseconds stream of a kTimestampMicroNano node.
    uint32_t nanos_offset = 0;
    bool supported = true;
    std::vector<std::unique_ptr<SchemaNode>> children;
};

/// Rebuilds the schema tree from its flattened, pre-order serialization.
Result<std::unique_ptr<SchemaNode>> ParseSchemaTree(const std::vector<SchemaNodeInfo>& nodes);

/// Flattens a tree built by `BuildSchemaTree` into its pre-order serialization.
std::vector<SchemaNodeInfo> FlattenSchemaTree(const SchemaNode& root);

/// Builds the schema tree for writing `schema`. Stream offsets are assigned in pre-order, so
/// each node's offset equals its index in the serialized schema. Returns an error naming the
/// first field whose type Nimble cannot store, or a field name repeated within a row at any
/// level, which the reader, matching fields by name, could not read back.
Result<std::unique_ptr<SchemaNode>> BuildSchemaTree(const arrow::Schema& schema);

/// Number of streams used by the tree (one past the largest stream offset).
uint32_t StreamCount(const SchemaNode& root);

/// Arrow schema for a file written without an Arrow schema, such as by other writers.
Result<std::shared_ptr<arrow::Schema>> InferArrowSchema(const SchemaNode& root);

/// `type` with the fields of every struct in it reordered into the order of the children of the
/// Nimble row they are read from, matched by name. Decoding pairs struct fields with row children
/// by position, so a file whose Arrow schema lists fields in another order than its Nimble schema
/// would otherwise read same-typed fields from each other's streams. Rows whose children are
/// unnamed, and types that do not match `node`, are returned as they are for CheckArrowType() to
/// reject. Returns an error naming a field of a named row that `type` lacks.
Result<std::shared_ptr<arrow::DataType>> AlignArrowType(
    const std::shared_ptr<arrow::DataType>& type, const SchemaNode& node);

/// AlignArrowType() of the fields of `schema` against the top-level row `root`, keeping the
/// schema metadata.
Result<std::shared_ptr<arrow::Schema>> AlignArrowSchema(const arrow::Schema& schema,
                                                        const SchemaNode& root);

/// Checks that `type` can be read from `node`, recursively, pairing struct fields with row
/// children by position: align `type` first with AlignArrowType().
Status CheckArrowType(const std::shared_ptr<arrow::DataType>& type, const SchemaNode& node);

}  // namespace paimon::nimble
