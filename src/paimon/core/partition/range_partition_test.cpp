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

#include "paimon/core/partition/range_partition.h"

#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "fmt/format.h"
#include "gtest/gtest.h"
#include "paimon/core/core_options.h"
#include "paimon/defs.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/testing/utils/binary_row_generator.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {

class RangePartitionPrunerTest : public ::testing::Test {
 protected:
    static Literal Str(const std::string& value) {
        return Literal(FieldType::STRING, value.data(), value.size());
    }

    static std::shared_ptr<Predicate> EventEqual(const std::string& value) {
        return PredicateBuilder::Equal(/*field_index=*/1, "event", FieldType::STRING, Str(value));
    }

    static std::shared_ptr<Predicate> EventIn(const std::vector<std::string>& values) {
        std::vector<Literal> literals;
        for (const auto& value : values) {
            literals.push_back(Str(value));
        }
        return PredicateBuilder::In(/*field_index=*/1, "event", FieldType::STRING, literals);
    }

    static std::shared_ptr<Predicate> DateEqual(const std::string& value) {
        return PredicateBuilder::Equal(/*field_index=*/0, "dt", FieldType::STRING, Str(value));
    }

    Result<std::unique_ptr<RangePartitionPruner>> CreatePruner(
        const std::shared_ptr<Predicate>& predicate) const {
        PAIMON_ASSIGN_OR_RAISE(CoreOptions core_options, CoreOptions::FromMap(options_));
        return RangePartitionPruner::Create(core_options, {"dt", "event"}, predicate);
    }

    /// Labels among "~", "~b" and "~c" that are read for `predicate`.
    void CheckLabels(const std::shared_ptr<Predicate>& predicate,
                     const std::set<std::string>& expected) const {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<RangePartitionPruner> pruner, CreatePruner(predicate));
        ASSERT_TRUE(pruner);
        std::set<std::string> actual;
        for (const std::string label : {"~", "~b", "~c"}) {
            if (pruner->ShouldRead(BinaryRowGenerator::GenerateRow({std::string("20260101"), label},
                                                                   pool_.get()))) {
                actual.insert(label);
            }
        }
        ASSERT_EQ(actual, expected);
    }

    void CheckNoPruner(const std::shared_ptr<Predicate>& predicate) const {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<RangePartitionPruner> pruner, CreatePruner(predicate));
        ASSERT_FALSE(pruner);
    }

    std::shared_ptr<MemoryPool> pool_ = GetDefaultPool();
    std::map<std::string, std::string> options_ = {
        {Options::RANGE_PARTITION_RULE_BASED_PRUNING_ENABLED, "true"},
        {"paimon.dynamic.range.partition.conf.0",
         R"({"cols":[{"event":"~"}],"rules":[[["a","b"]],[["c"]]]})"}};
};

TEST(RangePartitionTest, TestGetPartitionKeys) {
    ASSERT_OK_AND_ASSIGN(std::set<std::string> keys, RangePartition::GetPartitionKeys({}));
    ASSERT_TRUE(keys.empty());

    ASSERT_OK_AND_ASSIGN(
        keys, RangePartition::GetPartitionKeys({{"paimon.static.range.partition.conf.0",
                                                 R"({"cols":[{"app":"^"},{"event":"~"}]})"}}));
    ASSERT_EQ(keys, std::set<std::string>({"app", "event"}));

    // Pieces are joined in numeric order, so that piece 10 follows piece 9.
    std::map<std::string, std::string> options;
    const std::string conf = R"({"cols":[{"event":"~"}],"rules":[]})";
    for (size_t i = 0; i < conf.size(); ++i) {
        options[fmt::format("paimon.dynamic.range.partition.conf.{}", i)] = conf.substr(i, 1);
    }
    ASSERT_OK_AND_ASSIGN(keys, RangePartition::GetPartitionKeys(options));
    ASSERT_EQ(keys, std::set<std::string>({"event"}));
}

TEST(RangePartitionTest, TestInvalidConf) {
    for (const std::string conf : {"{", "[]", "{}", R"({"cols":[{"event":1}]})"}) {
        ASSERT_NOK_WITH_MSG(
            RangePartition::GetPartitionKeys({{"paimon.dynamic.range.partition.conf.0", conf}}),
            "range partition conf");
    }
}

TEST_F(RangePartitionPrunerTest, TestEqualAndIn) {
    CheckLabels(EventEqual("a"), {"~b"});
    CheckLabels(EventEqual("c"), {"~c"});
    CheckLabels(EventEqual("other"), {"~"});
    CheckLabels(EventIn({"b", "other"}), {"~", "~b"});
}

TEST_F(RangePartitionPrunerTest, TestCompoundPredicate) {
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> predicate,
                         PredicateBuilder::And({DateEqual("20260101"), EventEqual("a")}));
    CheckLabels(predicate, {"~b"});
    ASSERT_OK_AND_ASSIGN(predicate,
                         PredicateBuilder::And({EventIn({"a", "c"}), EventIn({"c", "other"})}));
    CheckLabels(predicate, {"~c"});
    ASSERT_OK_AND_ASSIGN(predicate, PredicateBuilder::And({EventEqual("a"), EventEqual("c")}));
    CheckLabels(predicate, {});
    ASSERT_OK_AND_ASSIGN(predicate, PredicateBuilder::Or({predicate, EventEqual("other")}));
    CheckLabels(predicate, {"~"});
    ASSERT_OK_AND_ASSIGN(predicate, PredicateBuilder::Or({EventEqual("a"), DateEqual("20260101")}));
    CheckNoPruner(predicate);
}

TEST_F(RangePartitionPrunerTest, TestNoPruner) {
    CheckNoPruner(nullptr);
    CheckNoPruner(DateEqual("20260101"));
    CheckNoPruner(
        PredicateBuilder::NotEqual(/*field_index=*/1, "event", FieldType::STRING, Str("a")));
    // Rules may have changed since the partitions were written, so pruning is off by default.
    options_.erase(Options::RANGE_PARTITION_RULE_BASED_PRUNING_ENABLED);
    CheckNoPruner(EventEqual("a"));
}

TEST_F(RangePartitionPrunerTest, TestSeveralRangeColumns) {
    options_["paimon.dynamic.range.partition.conf.0"] =
        R"({"cols":[{"dt":"^"},{"event":"~"}],"rules":[[["20260101"],["a"]]]})";
    CheckNoPruner(EventEqual("a"));
}

TEST_F(RangePartitionPrunerTest, TestUnknownLabelAndNullAreRead) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RangePartitionPruner> pruner,
                         CreatePruner(EventEqual("a")));
    ASSERT_TRUE(pruner);
    ASSERT_TRUE(pruner->ShouldRead(BinaryRowGenerator::GenerateRow(
        {std::string("20260101"), std::string("~unknown")}, pool_.get())));
    ASSERT_TRUE(pruner->ShouldRead(
        BinaryRowGenerator::GenerateRow({std::string("20260101"), NullType()}, pool_.get())));
}

TEST_F(RangePartitionPrunerTest, TestInvalidRule) {
    options_["paimon.dynamic.range.partition.conf.0"] =
        R"({"cols":[{"event":"~"}],"rules":[[[]]]})";
    ASSERT_NOK_WITH_MSG(CreatePruner(EventEqual("a")), "non-empty value set");
}

}  // namespace paimon::test
