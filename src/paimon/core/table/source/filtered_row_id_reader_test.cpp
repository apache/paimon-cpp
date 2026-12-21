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

#include "paimon/core/table/source/filtered_row_id_reader.h"

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "arrow/api.h"
#include "gtest/gtest.h"
#include "paimon/common/types/data_field.h"
#include "paimon/core/core_options.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/testing/utils/snapshot_test_helper.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/utils/roaring_bitmap64.h"

namespace paimon::test {
class FilteredRowIdReaderTest : public ::testing::Test {
 protected:
    void SetUp() override {
        std::vector<DataField> fields = {
            DataField(0, arrow::field("a", arrow::int32())),
            DataField(1, arrow::field("b", arrow::utf8())),
        };
        table_schema_ = std::make_shared<TableSchema>(
            /*version=*/1, /*id=*/0, fields, /*highest_field_id=*/1,
            /*partition_keys=*/std::vector<std::string>(),
            /*primary_keys=*/std::vector<std::string>(),
            /*options=*/std::map<std::string, std::string>(), /*comment=*/std::nullopt,
            /*time_millis=*/0);
    }

    static bool IsExact(RoaringBitmap64 uncertain_rows) {
        GlobalIndexEvaluatorImpl::Evaluation evaluation;
        evaluation.uncertain_rows = std::move(uncertain_rows);
        return FilteredRowIdReader::IsExact(evaluation);
    }

    static std::shared_ptr<Predicate> AEquals(int32_t value) {
        return PredicateBuilder::Equal(0, "a", FieldType::INT, Literal(value));
    }

    static Literal BLiteral() {
        return Literal(FieldType::STRING, "x", 1);
    }

    std::shared_ptr<TableSchema> table_schema_;
};

TEST_F(FilteredRowIdReaderTest, TestExactnessDependsOnUncertainRows) {
    ASSERT_TRUE(IsExact(RoaringBitmap64()));
    ASSERT_FALSE(IsExact(RoaringBitmap64::From({0})));
    ASSERT_FALSE(IsExact(RoaringBitmap64::From({1, 3})));
}

TEST_F(FilteredRowIdReaderTest, TestLoadPlannedSnapshotAndRefineCandidates) {
    ASSERT_OK_AND_ASSIGN(CoreOptions options, CoreOptions::FromMap({}));
    Snapshot planned = BuildTestSnapshot(7);
    ASSERT_OK_AND_ASSIGN(Snapshot loaded,
                         FilteredRowIdReader::LoadSnapshot(options, "/nonexistent", 7, planned));
    ASSERT_EQ(loaded.Id(), 7);
    ASSERT_NOK_WITH_MSG(FilteredRowIdReader::LoadSnapshot(options, "/nonexistent", 8, planned),
                        "planned snapshot 7 does not match requested snapshot 8");

    FilteredRowIdReader reader("/nonexistent", table_schema_, options, nullptr, AEquals(1), 7,
                               nullptr, nullptr, planned);
    ASSERT_OK_AND_ASSIGN(RoaringBitmap64 excluded,
                         reader.RefineCandidates(RoaringBitmap64::From({1, 2}), false));
    ASSERT_TRUE(excluded.IsEmpty());
    ASSERT_OK_AND_ASSIGN(RoaringBitmap64 empty, reader.RefineCandidates(RoaringBitmap64(), false));
    ASSERT_TRUE(empty.IsEmpty());
    ASSERT_OK_AND_ASSIGN(empty, reader.RefineCandidates(RoaringBitmap64(), true));
    ASSERT_TRUE(empty.IsEmpty());
    ASSERT_EQ(FilteredRowIdReader::DescribeFilterFields(nullptr), "<unknown>");
    ASSERT_EQ(FilteredRowIdReader::DescribeFilterFields(AEquals(12345)), "[a]");
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> compound,
        PredicateBuilder::And(
            {PredicateBuilder::Equal(1, "b", FieldType::STRING, BLiteral()), AEquals(12345)}));
    ASSERT_EQ(FilteredRowIdReader::DescribeFilterFields(compound), "[a, b]");
}

}  // namespace paimon::test
