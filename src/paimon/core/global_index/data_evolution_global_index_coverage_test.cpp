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

#include "paimon/core/global_index/data_evolution_global_index_coverage.h"

#include <cstdint>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "paimon/common/global_index/multivalue/multi_value_index_file_meta.h"
#include "paimon/common/types/data_field.h"
#include "paimon/core/index/global_index_meta.h"
#include "paimon/core/index/index_file_meta.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/utils/range.h"

namespace paimon::test {
namespace {
std::shared_ptr<IndexFileMeta> NewIndexFile(
    const std::string& file_name, const Range& range, int32_t index_field_id,
    const std::optional<std::vector<int32_t>>& extra_field_ids = std::nullopt) {
    GlobalIndexMeta meta(range.from, range.to, index_field_id, extra_field_ids, nullptr);
    return std::make_shared<IndexFileMeta>("btree", file_name, 128, range.Count(), std::nullopt,
                                           std::nullopt, meta);
}

DataEvolutionGlobalIndexCoverage::DataRangesSupplier Ranges(const std::vector<Range>& ranges) {
    return [ranges]() -> Result<std::vector<Range>> { return ranges; };
}

DataEvolutionGlobalIndexCoverage::DataRangesSupplier Unused() {
    return []() -> Result<std::vector<Range>> {
        return Status::Invalid("data ranges are not needed");
    };
}
}  // namespace

TEST(DataEvolutionGlobalIndexCoverageTest, TestIndexedRangesOfOneField) {
    std::vector<std::shared_ptr<IndexFileMeta>> files = {
        NewIndexFile("a", Range(10, 19), 1),
        NewIndexFile("b", Range(0, 9), 1),
        NewIndexFile("overlap", Range(5, 14), 1),
        NewIndexFile("c", Range(30, 39), 1),
        NewIndexFile("other", Range(20, 29), 2),
        std::make_shared<IndexFileMeta>("deletion-vector", "dv", 128, 10, std::nullopt,
                                        std::nullopt)};
    ASSERT_EQ(DataEvolutionGlobalIndexCoverage::IndexedRanges(files, {1}),
              std::vector<Range>({Range(0, 19), Range(30, 39)}));
    ASSERT_EQ(DataEvolutionGlobalIndexCoverage::IndexedRanges(files, {3}), std::vector<Range>());
    ASSERT_EQ(DataEvolutionGlobalIndexCoverage::IndexedRanges(files, {}), std::vector<Range>());
}

TEST(DataEvolutionGlobalIndexCoverageTest, TestIndexedRangesIntersectFields) {
    std::vector<std::shared_ptr<IndexFileMeta>> files = {NewIndexFile("disjoint", Range(50, 59), 0),
                                                         NewIndexFile("a", Range(0, 49), 1),
                                                         NewIndexFile("b", Range(20, 79), 2)};
    ASSERT_EQ(DataEvolutionGlobalIndexCoverage::IndexedRanges(files, {1, 2}),
              std::vector<Range>({Range(20, 49)}));
    ASSERT_EQ(DataEvolutionGlobalIndexCoverage::IndexedRanges(files, {2}),
              std::vector<Range>({Range(20, 79)}));
    ASSERT_EQ(DataEvolutionGlobalIndexCoverage::IndexedRanges(files, {1, 4}), std::vector<Range>());
    ASSERT_TRUE(DataEvolutionGlobalIndexCoverage::IndexedRanges(files, {0, 1, 2}).empty());
}

TEST(DataEvolutionGlobalIndexCoverageTest, TestIndexedRangesIgnoreMultiFieldIndexes) {
    const std::vector<std::shared_ptr<IndexFileMeta>> multi_field_files = {
        NewIndexFile("multi", Range(0, 9), 1, std::vector<int32_t>({2}))};
    for (const std::set<int32_t>& field_ids :
         {std::set<int32_t>{1}, std::set<int32_t>{2}, std::set<int32_t>{1, 2}}) {
        SCOPED_TRACE(::testing::PrintToString(field_ids));
        ASSERT_TRUE(
            DataEvolutionGlobalIndexCoverage::IndexedRanges(multi_field_files, field_ids).empty());
    }

    std::vector<std::shared_ptr<IndexFileMeta>> mixed_files = multi_field_files;
    mixed_files.push_back(NewIndexFile("primary", Range(0, 5), 1));
    mixed_files.push_back(NewIndexFile("extra", Range(3, 9), 2, std::vector<int32_t>()));
    ASSERT_EQ(DataEvolutionGlobalIndexCoverage::IndexedRanges(mixed_files, {1}),
              std::vector<Range>({Range(0, 5)}));
    ASSERT_EQ(DataEvolutionGlobalIndexCoverage::IndexedRanges(mixed_files, {2}),
              std::vector<Range>({Range(3, 9)}));
    ASSERT_EQ(DataEvolutionGlobalIndexCoverage::IndexedRanges(mixed_files, {1, 2}),
              std::vector<Range>({Range(3, 5)}));
}

TEST(DataEvolutionGlobalIndexCoverageTest, TestFullExcludesIndexedRangesFromNextRowId) {
    ASSERT_OK_AND_ASSIGN(
        std::vector<Range> ranges,
        DataEvolutionGlobalIndexCoverage::UnindexedRanges(
            GlobalIndexSearchMode::FULL, 100,
            {Range(50, 59), Range(0, 9), Range(10, 19), Range(95, 120)}, Unused()));
    ASSERT_EQ(ranges, std::vector<Range>({Range(20, 49), Range(60, 94)}));

    ASSERT_OK_AND_ASSIGN(ranges, DataEvolutionGlobalIndexCoverage::UnindexedRanges(
                                     GlobalIndexSearchMode::FULL, 100, {Range(0, 99)}, Unused()));
    ASSERT_TRUE(ranges.empty());

    ASSERT_OK_AND_ASSIGN(ranges, DataEvolutionGlobalIndexCoverage::UnindexedRanges(
                                     GlobalIndexSearchMode::FULL, 100, {}, Unused()));
    ASSERT_EQ(ranges, std::vector<Range>({Range(0, 99)}));
}

TEST(DataEvolutionGlobalIndexCoverageTest, TestDetailExcludesIndexedRangesFromDataFiles) {
    ASSERT_OK_AND_ASSIGN(std::vector<Range> ranges,
                         DataEvolutionGlobalIndexCoverage::UnindexedRanges(
                             GlobalIndexSearchMode::DETAIL, 100, {Range(0, 14)},
                             Ranges({Range(60, 69), Range(0, 9), Range(10, 19), Range(65, 79)})));
    ASSERT_EQ(ranges, std::vector<Range>({Range(15, 19), Range(60, 79)}));

    ASSERT_OK_AND_ASSIGN(
        ranges, DataEvolutionGlobalIndexCoverage::UnindexedRanges(
                    GlobalIndexSearchMode::DETAIL, 100, {}, Ranges({Range(2, 3), Range(7, 9)})));
    ASSERT_EQ(ranges, std::vector<Range>({Range(2, 3), Range(7, 9)}));
    ASSERT_OK_AND_ASSIGN(ranges, DataEvolutionGlobalIndexCoverage::UnindexedRanges(
                                     GlobalIndexSearchMode::DETAIL, 100, {}, Ranges({})));
    ASSERT_TRUE(ranges.empty());
    ASSERT_OK_AND_ASSIGN(ranges, DataEvolutionGlobalIndexCoverage::UnindexedRanges(
                                     GlobalIndexSearchMode::DETAIL, 100, {Range(0, 99)},
                                     Ranges({Range(0, 9), Range(60, 79)})));
    ASSERT_TRUE(ranges.empty());

    ASSERT_NOK_WITH_MSG(DataEvolutionGlobalIndexCoverage::UnindexedRanges(
                            GlobalIndexSearchMode::DETAIL, 100, {}, Unused()),
                        "data ranges are not needed");
}

TEST(DataEvolutionGlobalIndexCoverageTest, TestSkipUnindexedRanges) {
    ASSERT_OK_AND_ASSIGN(std::vector<Range> ranges,
                         DataEvolutionGlobalIndexCoverage::UnindexedRanges(
                             GlobalIndexSearchMode::FAST, 100, {}, Unused()));
    ASSERT_TRUE(ranges.empty());
    for (const std::optional<int64_t>& next_row_id :
         {std::optional<int64_t>(), std::optional<int64_t>(0), std::optional<int64_t>(-1)}) {
        for (GlobalIndexSearchMode mode :
             {GlobalIndexSearchMode::FULL, GlobalIndexSearchMode::DETAIL}) {
            ASSERT_OK_AND_ASSIGN(ranges, DataEvolutionGlobalIndexCoverage::UnindexedRanges(
                                             mode, next_row_id, {}, Unused()));
            ASSERT_TRUE(ranges.empty());
        }
    }
}

TEST(DataEvolutionGlobalIndexCoverageTest, TestArrayRowChildCoveragePerShard) {
    auto pool = GetDefaultPool();
    std::shared_ptr<Bytes> dummy_bounds = Bytes::AllocateBytes("bounds", pool.get());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> meta_both,
                         MultiValueIndexFileMeta({11, 12}, dummy_bounds).Serialize(pool.get()));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> meta_key_only,
                         MultiValueIndexFileMeta({12}, dummy_bounds).Serialize(pool.get()));

    auto make_mv_file = [](const std::string& name, const Range& range, int32_t field_id,
                           const std::shared_ptr<Bytes>& index_meta) {
        GlobalIndexMeta meta(range.from, range.to, field_id, std::nullopt, index_meta);
        return std::make_shared<IndexFileMeta>("multivalue", name, 128, range.Count(), std::nullopt,
                                               std::nullopt, meta);
    };

    // Shard [0, 9] indexes {11, 12}; shard [10, 19] indexes {12} only; [20, 29] has no index.
    std::vector<std::shared_ptr<IndexFileMeta>> files = {
        make_mv_file("s0", Range(0, 9), 0, meta_both),
        make_mv_file("s1", Range(10, 19), 0, meta_key_only),
    };

    auto child_struct = DataField::ConvertDataFieldsToArrowStructType(
        {DataField(11, arrow::field("tag_id", arrow::int64())),
         DataField(12, arrow::field("tag_key", arrow::utf8()))});
    auto schema = std::make_shared<TableSchema>(
        /*version=*/1, /*id=*/0,
        std::vector<DataField>{DataField(0, arrow::field("tags", arrow::list(child_struct)))},
        /*highest_field_id=*/12, /*partition_keys=*/std::vector<std::string>(),
        /*primary_keys=*/std::vector<std::string>(), std::map<std::string, std::string>(),
        std::nullopt, 0);

    auto p_id = PredicateBuilder::ArrayFieldContains(0, "tags", "tag_id", FieldType::BIGINT,
                                                     Literal(static_cast<int64_t>(10)));
    auto p_key = PredicateBuilder::ArrayFieldContains(0, "tags", "tag_key", FieldType::STRING,
                                                      Literal(FieldType::STRING, "room", 4));
    ASSERT_OK_AND_ASSIGN(auto p_both, PredicateBuilder::And({p_id, p_key}));

    ASSERT_OK_AND_ASSIGN(auto targets_id,
                         DataEvolutionGlobalIndexCoverage::CollectFieldTargets(*schema, p_id));
    ASSERT_OK_AND_ASSIGN(
        std::vector<Range> covered_id,
        DataEvolutionGlobalIndexCoverage::IndexedRangesForTargets(files, targets_id));
    ASSERT_EQ(covered_id, std::vector<Range>({Range(0, 9)}));

    ASSERT_OK_AND_ASSIGN(auto targets_key,
                         DataEvolutionGlobalIndexCoverage::CollectFieldTargets(*schema, p_key));
    ASSERT_OK_AND_ASSIGN(
        std::vector<Range> covered_key,
        DataEvolutionGlobalIndexCoverage::IndexedRangesForTargets(files, targets_key));
    ASSERT_EQ(covered_key, std::vector<Range>({Range(0, 19)}));

    ASSERT_OK_AND_ASSIGN(auto targets_both,
                         DataEvolutionGlobalIndexCoverage::CollectFieldTargets(*schema, p_both));
    ASSERT_OK_AND_ASSIGN(
        std::vector<Range> covered_both,
        DataEvolutionGlobalIndexCoverage::IndexedRangesForTargets(files, targets_both));
    ASSERT_EQ(covered_both, std::vector<Range>({Range(0, 9)}));
}

}  // namespace paimon::test
