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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "arrow/api.h"
#include "paimon/common/global_index/bitmap/lazy_filtered_bitmap_reader.h"
#include "paimon/executor.h"
#include "paimon/global_index/global_index_io_meta.h"
#include "paimon/global_index/global_index_reader.h"
#include "paimon/global_index/io/global_index_file_reader.h"
#include "paimon/memory/memory_pool.h"

namespace paimon {

class KeySerializer;

/// Reader for Java-compatible multivalue global indexes over ARRAY<T> and ARRAY<ROW> columns.
class MultiValueBitmapIndexReader : public GlobalIndexReader {
 public:
    static Result<std::shared_ptr<MultiValueBitmapIndexReader>> Create(
        const std::shared_ptr<GlobalIndexFileReader>& file_reader,
        const std::vector<GlobalIndexIOMeta>& files,
        const std::shared_ptr<arrow::DataType>& element_type, int64_t fallback_scan_max_size,
        int64_t total_row_count, const std::shared_ptr<MemoryPool>& pool,
        const std::shared_ptr<Executor>& executor);

    static bool SupportsArrayField(Function::Type function_type,
                                   const std::vector<Literal>& literals);

    static Result<std::shared_ptr<KeySerializer>> CreateChildSerializer(
        const std::shared_ptr<arrow::DataType>& child_type,
        const std::shared_ptr<MemoryPool>& pool);

    static Result<std::shared_ptr<Bytes>> EncodeFieldKey(int32_t field_id,
                                                         const KeySerializer& serializer,
                                                         const Literal& value, MemoryPool* pool);

    Result<std::shared_ptr<GlobalIndexResult>> VisitIsNotNull() override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitIsNull() override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitEqual(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitNotEqual(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitLessThan(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitLessOrEqual(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitGreaterThan(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitGreaterOrEqual(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitIn(
        const std::vector<Literal>& literals) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitNotIn(
        const std::vector<Literal>& literals) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitStartsWith(const Literal& prefix) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitEndsWith(const Literal& suffix) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitContains(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitLike(const Literal& literal) override;

    Result<std::shared_ptr<GlobalIndexResult>> VisitArrayContains(const Literal& literal) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitArraysOverlap(
        const std::vector<Literal>& literals) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitArrayContainsAll(
        const std::vector<Literal>& literals) override;
    Result<std::shared_ptr<GlobalIndexResult>> VisitArrayField(
        int32_t field_id, Function::Type function_type,
        const std::vector<Literal>& literals) override;

    Result<std::shared_ptr<ScoredGlobalIndexResult>> VisitVectorSearch(
        const std::shared_ptr<VectorSearch>& vector_search) override;
    Result<std::shared_ptr<ScoredGlobalIndexResult>> VisitFullTextSearch(
        const std::shared_ptr<FullTextSearch>& full_text_search) override;

    bool IsThreadSafe() const override {
        return false;
    }

    std::string GetIndexType() const override {
        return "multivalue";
    }

    const std::set<int32_t>& IndexedChildren() const {
        return indexed_children_;
    }

 private:
    MultiValueBitmapIndexReader(std::shared_ptr<KeySerializer> key_serializer,
                                std::shared_ptr<LazyFilteredBitmapReader> bitmap_reader,
                                bool is_row_array,
                                std::map<int32_t, std::shared_ptr<arrow::DataType>> child_types,
                                std::set<int32_t> indexed_children,
                                std::shared_ptr<MemoryPool> pool);

    Result<std::optional<Literal>> EncodeChildQueryKey(
        int32_t field_id, const std::shared_ptr<arrow::DataType>& child_type,
        const KeySerializer& child_serializer, const Literal& literal) const;

    Result<std::shared_ptr<GlobalIndexResult>> IntersectKeys(const std::vector<Literal>& keys);

    std::shared_ptr<KeySerializer> key_serializer_;
    std::shared_ptr<LazyFilteredBitmapReader> bitmap_reader_;
    bool is_row_array_;
    std::map<int32_t, std::shared_ptr<arrow::DataType>> child_types_;
    std::set<int32_t> indexed_children_;
    std::shared_ptr<MemoryPool> pool_;
};

}  // namespace paimon
