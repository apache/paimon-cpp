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

#include "paimon/core/operation/key_tuple_filter.h"

#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "arrow/api.h"
#include "gtest/gtest.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/types/data_field.h"
#include "paimon/core/io/data_file_meta.h"
#include "paimon/core/manifest/file_kind.h"
#include "paimon/core/manifest/file_source.h"
#include "paimon/core/manifest/manifest_entry.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/stats/simple_stats.h"
#include "paimon/core/table/bucket_mode.h"
#include "paimon/data/decimal.h"
#include "paimon/data/timestamp.h"
#include "paimon/defs.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/testing/utils/binary_row_generator.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {

class KeyTupleFilterTest : public ::testing::Test {
 public:
    static ManifestEntry MakeEntry(const BinaryRow& min_key, const BinaryRow& max_key,
                                   int32_t bucket = 0, int64_t schema_id = 0) {
        return ManifestEntry(
            FileKind::Add(), BinaryRow::EmptyRow(), bucket, /*total_buckets=*/4,
            std::make_shared<DataFileMeta>(
                "data.parquet", /*file_size=*/1024, /*row_count=*/100, min_key, max_key,
                SimpleStats::EmptyStats(), SimpleStats::EmptyStats(),
                /*min_sequence_number=*/0, /*max_sequence_number=*/99, schema_id, /*level=*/5,
                std::vector<std::optional<std::string>>(), Timestamp(0, 0),
                /*delete_row_count=*/0, /*embedded_index=*/nullptr, FileSource::Compact(),
                /*value_stats_cols=*/std::nullopt, /*external_path=*/std::nullopt,
                /*first_row_id=*/std::nullopt, /*write_cols=*/std::nullopt,
                /*column_max_sequence_numbers=*/std::nullopt));
    }

 protected:
    std::shared_ptr<MemoryPool> pool_ = GetDefaultPool();
};

TEST_F(KeyTupleFilterTest, ReturnsNullptrWhenNotApplicableOrUnsafe) {
    auto schema = DataField::ConvertDataFieldsToArrowSchema(
        {DataField(0, arrow::field("k0", arrow::utf8(), /*nullable=*/false)),
         DataField(1, arrow::field("k1", arrow::int64(), /*nullable=*/false)),
         DataField(2, arrow::field("ts", arrow::timestamp(arrow::TimeUnit::MILLI),
                                   /*nullable=*/false)),
         DataField(3, arrow::field("dec", arrow::decimal128(10, 2), /*nullable=*/false))});
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<TableSchema> table_schema,
        TableSchema::Create(/*schema_id=*/0, schema, /*partition_keys=*/{},
                            /*primary_keys=*/{"k0", "k1", "ts", "dec"}, {{"bucket", "4"}}));
    std::vector<std::string> trimmed_pk = {"k0", "k1", "ts", "dec"};

    // Null / empty inputs return nullptr safely.
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyTupleFilter> null_pred,
                         KeyTupleFilter::Create(nullptr, table_schema, trimmed_pk, pool_));
    ASSERT_EQ(null_pred, nullptr);
    auto eq_k0 =
        PredicateBuilder::Equal(0, "k0", FieldType::STRING, Literal(FieldType::STRING, "a", 1));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyTupleFilter> empty_pk,
                         KeyTupleFilter::Create(eq_k0, table_schema, {}, pool_));
    ASSERT_EQ(empty_pk, nullptr);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyTupleFilter> null_pool,
                         KeyTupleFilter::Create(eq_k0, table_schema, trimmed_pk, nullptr));
    ASSERT_EQ(null_pool, nullptr);

    // Missing leading key column returns nullptr.
    auto eq_k1 =
        PredicateBuilder::Equal(1, "k1", FieldType::BIGINT, Literal(static_cast<int64_t>(7)));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyTupleFilter> no_leading,
                         KeyTupleFilter::Create(eq_k1, table_schema, trimmed_pk, pool_));
    ASSERT_EQ(no_leading, nullptr);

    // Sub-ms compact timestamp and lossy decimal return nullptr.
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> compact_nano_pred,
        PredicateBuilder::And(
            {eq_k0, eq_k1,
             PredicateBuilder::Equal(2, "ts", FieldType::TIMESTAMP, Literal(Timestamp(1000, 1)))}));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<KeyTupleFilter> nano_filter,
        KeyTupleFilter::Create(compact_nano_pred, table_schema, trimmed_pk, pool_));
    ASSERT_EQ(nano_filter, nullptr);

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> lossy_dec_pred,
        PredicateBuilder::And(
            {eq_k0, eq_k1,
             PredicateBuilder::Equal(2, "ts", FieldType::TIMESTAMP, Literal(Timestamp(1000, 0))),
             PredicateBuilder::Equal(3, "dec", FieldType::DECIMAL,
                                     Literal(Decimal(10, 3, 2005)))}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyTupleFilter> lossy_filter,
                         KeyTupleFilter::Create(lossy_dec_pred, table_schema, trimmed_pk, pool_));
    ASSERT_EQ(lossy_filter, nullptr);
}

TEST_F(KeyTupleFilterTest, StopsPrefixBeforeFloatingPointKey) {
    // Leading DOUBLE PK disables tuple pruning completely (even for finite non-zero literals).
    {
        auto leading_double_schema = DataField::ConvertDataFieldsToArrowSchema(
            {DataField(0, arrow::field("fk", arrow::float64(), /*nullable=*/false)),
             DataField(1, arrow::field("ik", arrow::int32(), /*nullable=*/false))});
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<TableSchema> table_schema,
            TableSchema::Create(/*schema_id=*/0, leading_double_schema, /*partition_keys=*/{},
                                /*primary_keys=*/{"fk", "ik"}, {{"bucket", "4"}}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> pred,
                             PredicateBuilder::And(
                                 {PredicateBuilder::Equal(0, "fk", FieldType::DOUBLE, Literal(1.0)),
                                  PredicateBuilder::Equal(1, "ik", FieldType::INT, Literal(0))}));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyTupleFilter> filter,
                             KeyTupleFilter::Create(pred, table_schema, {"fk", "ik"}, pool_));
        ASSERT_EQ(filter, nullptr);
    }

    // Leading FLOAT PK also disables tuple pruning completely.
    {
        auto leading_float_schema = DataField::ConvertDataFieldsToArrowSchema(
            {DataField(0, arrow::field("fk", arrow::float32(), /*nullable=*/false)),
             DataField(1, arrow::field("ik", arrow::int32(), /*nullable=*/false))});
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<TableSchema> table_schema,
            TableSchema::Create(/*schema_id=*/0, leading_float_schema, /*partition_keys=*/{},
                                /*primary_keys=*/{"fk", "ik"}, {{"bucket", "4"}}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> pred,
                             PredicateBuilder::And(
                                 {PredicateBuilder::Equal(0, "fk", FieldType::FLOAT, Literal(1.0f)),
                                  PredicateBuilder::Equal(1, "ik", FieldType::INT, Literal(0))}));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyTupleFilter> filter,
                             KeyTupleFilter::Create(pred, table_schema, {"fk", "ik"}, pool_));
        ASSERT_EQ(filter, nullptr);
    }

    // Composite PK (STRING, DOUBLE, BIGINT): prefix stops before DOUBLE so k0='a' still prunes,
    // while k1 (DOUBLE) and k2 (BIGINT) are excluded from tuple bounds.
    {
        auto schema = DataField::ConvertDataFieldsToArrowSchema(
            {DataField(0, arrow::field("k0", arrow::utf8(), /*nullable=*/false)),
             DataField(1, arrow::field("k1", arrow::float64(), /*nullable=*/false)),
             DataField(2, arrow::field("k2", arrow::int64(), /*nullable=*/false))});
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<TableSchema> table_schema,
            TableSchema::Create(/*schema_id=*/0, schema, /*partition_keys=*/{},
                                /*primary_keys=*/{"k0", "k1", "k2"}, {{"bucket", "4"}}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> pred,
                             PredicateBuilder::And(
                                 {PredicateBuilder::Equal(0, "k0", FieldType::STRING,
                                                          Literal(FieldType::STRING, "a", 1)),
                                  PredicateBuilder::Equal(1, "k1", FieldType::DOUBLE, Literal(1.0)),
                                  PredicateBuilder::Equal(2, "k2", FieldType::BIGINT,
                                                          Literal(static_cast<int64_t>(42)))}));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyTupleFilter> filter,
                             KeyTupleFilter::Create(pred, table_schema, {"k0", "k1", "k2"}, pool_));
        ASSERT_NE(filter, nullptr);

        // Pruned by safe leading prefix k0='a' < 'b'.
        ManifestEntry pruned_entry = MakeEntry(
            BinaryRowGenerator::GenerateRow(
                {std::string("b"), static_cast<double>(0.0), static_cast<int64_t>(0)}, pool_.get()),
            BinaryRowGenerator::GenerateRow(
                {std::string("c"), static_cast<double>(9.0), static_cast<int64_t>(99)},
                pool_.get()));
        ASSERT_FALSE(filter->Test(pruned_entry));

        // Kept even though k1=1.0 is below min_key.k1=2.0, because DOUBLE stops the prefix
        // (protects against an interior NaN making floating-point min_key/max_key non-monotonic).
        ManifestEntry kept_entry = MakeEntry(
            BinaryRowGenerator::GenerateRow(
                {std::string("a"), static_cast<double>(2.0), static_cast<int64_t>(0)}, pool_.get()),
            BinaryRowGenerator::GenerateRow(
                {std::string("a"), static_cast<double>(4.0), static_cast<int64_t>(99)},
                pool_.get()));
        ASSERT_TRUE(filter->Test(kept_entry));

        // NaN literal on the excluded DOUBLE column still allows pruning on safe prefix k0='a'.
        const double kNan = std::numeric_limits<double>::quiet_NaN();
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<Predicate> nan_pred,
            PredicateBuilder::And(
                {PredicateBuilder::Equal(0, "k0", FieldType::STRING,
                                         Literal(FieldType::STRING, "a", 1)),
                 PredicateBuilder::Equal(1, "k1", FieldType::DOUBLE, Literal(kNan))}));
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<KeyTupleFilter> nan_prefix_filter,
            KeyTupleFilter::Create(nan_pred, table_schema, {"k0", "k1", "k2"}, pool_));
        ASSERT_NE(nan_prefix_filter, nullptr);
        ASSERT_FALSE(nan_prefix_filter->Test(pruned_entry));
        ASSERT_TRUE(nan_prefix_filter->Test(kept_entry));
    }
}

TEST_F(KeyTupleFilterTest, StopsPrefixAtMissingIntermediateKeyAndGuardsEntries) {
    auto schema = DataField::ConvertDataFieldsToArrowSchema(
        {DataField(0, arrow::field("pk0", arrow::utf8(), /*nullable=*/false)),
         DataField(1, arrow::field("pk1", arrow::utf8(), /*nullable=*/false)),
         DataField(2, arrow::field("pk2", arrow::int64(), /*nullable=*/false))});
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<TableSchema> table_schema,
        TableSchema::Create(/*schema_id=*/0, schema, /*partition_keys=*/{},
                            /*primary_keys=*/{"pk0", "pk1", "pk2"}, {{"bucket", "4"}}));
    std::vector<std::string> trimmed_pk = {"pk0", "pk1", "pk2"};

    // pk1 is missing, so only pk0='a' should be compared and pk2=50 must be excluded.
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> gap_pred,
        PredicateBuilder::And({PredicateBuilder::Equal(0, "pk0", FieldType::STRING,
                                                       Literal(FieldType::STRING, "a", 1)),
                               PredicateBuilder::Equal(2, "pk2", FieldType::BIGINT,
                                                       Literal(static_cast<int64_t>(50)))}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<KeyTupleFilter> filter,
                         KeyTupleFilter::Create(gap_pred, table_schema, trimmed_pk, pool_));
    ASSERT_NE(filter, nullptr);

    // min_key=('a','01',100), max_key=('a','99',10): must be kept because ('a','50',50) fits.
    ManifestEntry keep_entry = MakeEntry(
        BinaryRowGenerator::GenerateRow(
            {std::string("a"), std::string("01"), static_cast<int64_t>(100)}, pool_.get()),
        BinaryRowGenerator::GenerateRow(
            {std::string("a"), std::string("99"), static_cast<int64_t>(10)}, pool_.get()));
    ASSERT_TRUE(filter->Test(keep_entry));

    // Pruned by pk0 alone ('a' < 'b').
    ManifestEntry pruned_entry = MakeEntry(
        BinaryRowGenerator::GenerateRow(
            {std::string("b"), std::string("01"), static_cast<int64_t>(50)}, pool_.get()),
        BinaryRowGenerator::GenerateRow(
            {std::string("c"), std::string("99"), static_cast<int64_t>(50)}, pool_.get()));
    ASSERT_FALSE(filter->Test(pruned_entry));

    // Negative bucket and mismatched schema_id bypass pruning safely.
    ManifestEntry postpone_entry =
        MakeEntry(BinaryRowGenerator::GenerateRow(
                      {std::string("b"), std::string("01"), static_cast<int64_t>(50)}, pool_.get()),
                  BinaryRowGenerator::GenerateRow(
                      {std::string("c"), std::string("99"), static_cast<int64_t>(50)}, pool_.get()),
                  BucketModeDefine::POSTPONE_BUCKET, /*schema_id=*/0);
    ASSERT_TRUE(filter->Test(postpone_entry));

    ManifestEntry other_schema_entry =
        MakeEntry(BinaryRowGenerator::GenerateRow(
                      {std::string("b"), std::string("01"), static_cast<int64_t>(50)}, pool_.get()),
                  BinaryRowGenerator::GenerateRow(
                      {std::string("c"), std::string("99"), static_cast<int64_t>(50)}, pool_.get()),
                  /*bucket=*/0, /*schema_id=*/1);
    ASSERT_TRUE(filter->Test(other_schema_entry));
}

}  // namespace paimon::test
