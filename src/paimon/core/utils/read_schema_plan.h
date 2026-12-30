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

#pragma once

#include <memory>
#include <set>
#include <string>
#include <utility>

#include "arrow/type.h"
#include "paimon/core/schema/arrow_schema_validator.h"
#include "paimon/result.h"

namespace paimon {

/// Plans which fields a reader needs to produce the requested output.
///
/// Consider `SELECT name, id FROM users WHERE age >= 18 AND _ROW_ID > 100` on a table with
/// row tracking enabled. If any of `EnablePredicateFilter()`, `EnablePreciseFileIndexEvaluate()`
/// or `EnableLateMaterializing()` is enabled, the plan includes the predicate fields.
///
/// - `source_schema_ = [id, name, age, _ROW_ID, _SEQUENCE_NUMBER]` includes the table columns
///   and system fields available to predicates.
/// - `output_schema_ = [name, id]` specifies the requested columns and their order.
/// - `required_fields = {"age", "_ROW_ID"}` names the fields needed to evaluate the predicate.
/// - `read_schema_` preserves the output projection and appends any missing required fields in
///   source order. Here it is `[name, id, age, _ROW_ID]` before the final projection.
///
/// With all three options disabled, the same query needs only the output columns.
///
/// - `source_schema_ = [id, name, age, _ROW_ID, _SEQUENCE_NUMBER]`
/// - `output_schema_ = [name, id]`
/// - `required_fields = {}` because the reader needs no extra columns for row filtering.
/// - `read_schema_ = [name, id]` contains only the requested columns. The reader can return
///   candidate rows without materializing `age` or `_ROW_ID`.
class ReadSchemaPlan {
 public:
    static Result<std::shared_ptr<ReadSchemaPlan>> Create(
        const std::shared_ptr<arrow::Schema>& source_schema,
        const std::shared_ptr<arrow::Schema>& output_schema,
        const std::set<std::string>& required_fields) {
        if (!source_schema || !output_schema) {
            return Status::Invalid("ReadSchemaPlan requires non-null schemas");
        }
        for (const std::string& name : required_fields) {
            if (source_schema->GetFieldIndex(name) < 0) {
                return Status::Invalid("Cannot resolve required field: ", name);
            }
        }
        PAIMON_RETURN_NOT_OK(ArrowSchemaValidator::ValidateSchema(*output_schema));
        if (required_fields.empty() || source_schema->Equals(*output_schema)) {
            return std::shared_ptr<ReadSchemaPlan>(
                new ReadSchemaPlan(source_schema, output_schema, output_schema));
        }
        arrow::FieldVector fields = output_schema->fields();
        std::set<std::string> included;
        for (const auto& field : fields) {
            included.insert(field->name());
        }
        // Retain output order and nested projections; append dependencies in source order.
        for (const auto& field : source_schema->fields()) {
            if (required_fields.count(field->name()) != 0 &&
                included.insert(field->name()).second) {
                fields.push_back(field);
            }
        }
        return std::shared_ptr<ReadSchemaPlan>(new ReadSchemaPlan(
            source_schema, output_schema, arrow::schema(fields, output_schema->metadata())));
    }

    const std::shared_ptr<arrow::Schema>& GetSourceSchema() const {
        return source_schema_;
    }
    const std::shared_ptr<arrow::Schema>& GetReadSchema() const {
        return read_schema_;
    }
    const std::shared_ptr<arrow::Schema>& GetOutputSchema() const {
        return output_schema_;
    }
    bool NeedsProjection() const {
        return read_schema_->num_fields() != output_schema_->num_fields();
    }

 private:
    ReadSchemaPlan(std::shared_ptr<arrow::Schema> source_schema,
                   std::shared_ptr<arrow::Schema> output_schema,
                   std::shared_ptr<arrow::Schema> read_schema)
        : source_schema_(std::move(source_schema)),
          output_schema_(std::move(output_schema)),
          read_schema_(std::move(read_schema)) {}

    std::shared_ptr<arrow::Schema> source_schema_;
    std::shared_ptr<arrow::Schema> output_schema_;
    std::shared_ptr<arrow::Schema> read_schema_;
};
}  // namespace paimon
