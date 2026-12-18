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
#include <optional>
#include <string>
#include <vector>

#include "arrow/array/array_base.h"
#include "paimon/common/predicate/leaf_function.h"
#include "paimon/predicate/literal.h"
#include "paimon/result.h"

namespace paimon {

/// Base class for array membership LeafFunctions (`ARRAY_CONTAINS`, `ARRAYS_OVERLAP`,
/// `ARRAY_CONTAINS_ALL`).
class ArrayLeafFunction : public LeafFunction {
 public:
    static bool IsArrayFunction(Function::Type type) {
        return type == Function::Type::ARRAY_CONTAINS || type == Function::Type::ARRAYS_OVERLAP ||
               type == Function::Type::ARRAY_CONTAINS_ALL;
    }

    Result<std::vector<char>> Test(const arrow::Array& array, const std::vector<Literal>& literals,
                                   arrow::MemoryPool* pool) const override {
        return TestArray(array, /*child_field_name=*/std::nullopt, literals);
    }

    Result<std::vector<char>> TestArray(const arrow::Array& array,
                                        const std::optional<std::string>& child_field_name,
                                        const std::vector<Literal>& literals) const;

    Result<bool> Test(const Literal& value, const std::vector<Literal>& literals) const override;

    Result<bool> Test(int64_t row_count, const Literal& min_value, const Literal& max_value,
                      const std::optional<int64_t>& null_count,
                      const std::vector<Literal>& literals) const override;

    const LeafFunction* Negate() const override {
        return nullptr;
    }
};

/// A `LeafFunction` testing whether an array contains an element literal.
class ArrayContains : public ArrayLeafFunction {
 public:
    static const ArrayContains& Instance() {
        static const ArrayContains instance = ArrayContains();
        return instance;
    }

    Type GetType() const override {
        return Type::ARRAY_CONTAINS;
    }

    std::string ToString() const override {
        return "ArrayContains";
    }

 private:
    ArrayContains() = default;
};

/// A `LeafFunction` testing whether an array overlaps any of the literal elements.
class ArraysOverlap : public ArrayLeafFunction {
 public:
    static const ArraysOverlap& Instance() {
        static const ArraysOverlap instance = ArraysOverlap();
        return instance;
    }

    Type GetType() const override {
        return Type::ARRAYS_OVERLAP;
    }

    std::string ToString() const override {
        return "ArraysOverlap";
    }

 private:
    ArraysOverlap() = default;
};

/// A `LeafFunction` testing whether an array contains all of the literal elements.
class ArrayContainsAll : public ArrayLeafFunction {
 public:
    static const ArrayContainsAll& Instance() {
        static const ArrayContainsAll instance = ArrayContainsAll();
        return instance;
    }

    Type GetType() const override {
        return Type::ARRAY_CONTAINS_ALL;
    }

    std::string ToString() const override {
        return "ArrayContainsAll";
    }

 private:
    ArrayContainsAll() = default;
};

}  // namespace paimon
