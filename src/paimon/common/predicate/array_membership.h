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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "paimon/common/predicate/leaf_function.h"

namespace paimon {
class InternalArray;

/// Membership of scalar literals in a single ARRAY field.
class ArrayMembership final : public LeafFunction {
 public:
    ArrayMembership(Type type, const char* name) : type_(type), name_(name) {}

    Type GetType() const override {
        return type_;
    }

    std::string ToString() const override {
        return name_;
    }

    const LeafFunction* Negate() const override {
        return nullptr;
    }

    Result<std::vector<char>> Test(const arrow::Array& array, const std::vector<Literal>& literals,
                                   arrow::MemoryPool* pool) const override;

    Result<bool> Test(const std::shared_ptr<arrow::DataType>& element_type,
                      const InternalArray& array, const std::vector<Literal>& literals) const;

    Result<bool> Test(const Literal& value, const std::vector<Literal>& literals) const override {
        return Status::Invalid("Array membership requires an ARRAY field");
    }

    Result<bool> Test(int64_t row_count, const Literal& min_value, const Literal& max_value,
                      const std::optional<int64_t>& null_count,
                      const std::vector<Literal>& literals) const override;

 private:
    Type type_;
    const char* name_;
};
}  // namespace paimon
