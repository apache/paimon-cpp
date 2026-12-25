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

#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include "arrow/api.h"
#include "gtest/gtest.h"
#include "paimon/catalog/catalog.h"
#include "paimon/commit_context.h"
#include "paimon/common/data/binary_row.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/core/core_options.h"
#include "paimon/core/index/dynamic_bucket_index_maintainer.h"
#include "paimon/core/index/hash_bucket_assigner.h"
#include "paimon/core/index/hash_index_file.h"
#include "paimon/core/index/index_file_handler.h"
#include "paimon/core/index/partition_index.h"
#include "paimon/core/index/simple_hash_bucket_assigner.h"
#include "paimon/core/io/compact_increment.h"
#include "paimon/core/io/data_increment.h"
#include "paimon/core/manifest/index_manifest_file.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/bucket_mode.h"
#include "paimon/core/table/sink/commit_message_impl.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/core/utils/index_file_path_factories.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/defs.h"
#include "paimon/file_store_commit.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/testing/utils/binary_row_generator.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {
namespace {

class DynamicBucketAssignerTest : public ::testing::Test {
 protected:
    void SetUp() override {
        dir_ = UniqueTestDirectory::Create("local");
        ASSERT_NE(dir_, nullptr);
        table_path_ = PathUtil::JoinPath(dir_->Str(), "db.db/tbl");
        pool_ = GetDefaultPool();
        fs_ = std::make_shared<LocalFileSystem>();

        auto arrow_schema = arrow::schema({arrow::field("pt", arrow::int32(), /*nullable=*/false),
                                           arrow::field("k", arrow::int32(), /*nullable=*/false),
                                           arrow::field("v", arrow::int32())});
        ::ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(*arrow_schema, &c_schema).ok());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> catalog,
                             Catalog::Create(dir_->Str(), /*options=*/{}));
        ASSERT_OK(catalog->CreateDatabase("db", /*options=*/{}, /*ignore_if_exists=*/true));
        std::map<std::string, std::string> options = {
            {Options::FILE_FORMAT, "parquet"},
            {Options::BUCKET, "-1"},
            {Options::FILE_SYSTEM, "local"},
        };
        ASSERT_OK(catalog->CreateTable(Identifier("db", "tbl"), &c_schema,
                                       /*partition_keys=*/{"pt"}, /*primary_keys=*/{"pt", "k"},
                                       options, /*ignore_if_exists=*/false));

        SchemaManager schema_manager(fs_, table_path_);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> schema,
                             schema_manager.ReadSchema(/*schema_id=*/0));
        ASSERT_OK_AND_ASSIGN(CoreOptions core_options, CoreOptions::FromMap(schema->Options()));
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<FileStorePathFactory> path_factory,
            FileStorePathFactory::Create(
                table_path_, arrow_schema, schema->PartitionKeys(),
                core_options.GetPartitionDefaultName(), core_options.GetFileFormat()->Identifier(),
                core_options.DataFilePrefix(), core_options.LegacyPartitionNameEnabled(),
                /*external_paths=*/{},
                /*global_index_external_paths=*/{}, core_options.IndexFileInDataFileDir(),
                /*external_path_weights=*/{}, pool_));
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<IndexManifestFile> index_manifest_file,
            IndexManifestFile::Create(fs_, core_options.GetManifestFormat(),
                                      core_options.GetManifestCompression(), path_factory,
                                      BucketMode::HASH_DYNAMIC, pool_, core_options));
        index_handler_ = std::make_shared<IndexFileHandler>(
            fs_, std::move(index_manifest_file),
            std::make_shared<IndexFilePathFactories>(path_factory),
            core_options.DeletionVectorsBitmap64(), pool_);
        snapshot_manager_ = std::make_shared<SnapshotManager>(fs_, table_path_);

        CommitContextBuilder commit_ctx_builder(table_path_, commit_user_);
        commit_ctx_builder.AddOption(Options::FILE_SYSTEM, "local");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_ctx,
                             commit_ctx_builder.Finish());
        ASSERT_OK_AND_ASSIGN(commit_, FileStoreCommit::Create(std::move(commit_ctx)));
    }

    BinaryRow PartRow(int32_t pt) const {
        return BinaryRowGenerator::GenerateRow({pt}, pool_.get());
    }

    Result<std::unique_ptr<HashBucketAssigner>> CreateAssigner(int32_t num_channels,
                                                               int32_t num_assigners,
                                                               int32_t assign_id,
                                                               int64_t target_rows = 5,
                                                               int32_t max_buckets = -1) const {
        return HashBucketAssigner::Create(snapshot_manager_, commit_user_, index_handler_,
                                          num_channels, num_assigners, assign_id, target_rows,
                                          max_buckets, pool_);
    }

    std::shared_ptr<CommitMessage> MakeHashIndexCommitMessage(
        const BinaryRow& partition, int32_t bucket, const std::shared_ptr<IndexFileMeta>& file) {
        return std::make_shared<CommitMessageImpl>(
            partition, bucket, /*total_buckets=*/-1,
            DataIncrement(/*new_files=*/{}, /*deleted_files=*/{}, /*changelog_files=*/{},
                          /*new_index_files=*/{file}, /*deleted_index_files=*/{}),
            CompactIncrement(/*compact_before=*/{}, /*compact_after=*/{}, /*changelog_files=*/{}));
    }

    std::unique_ptr<UniqueTestDirectory> dir_;
    std::string table_path_;
    std::string commit_user_ = "test-user";
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<FileSystem> fs_;
    std::shared_ptr<IndexFileHandler> index_handler_;
    std::shared_ptr<SnapshotManager> snapshot_manager_;
    std::unique_ptr<FileStoreCommit> commit_;
};

}  // namespace

TEST(PartitionIndexTest, BucketBoundsAndValidation) {
    for (int32_t max_buckets : {-1, 32768}) {
        PartitionIndex index({}, {}, std::numeric_limits<int64_t>::max());
        const int32_t hash = 12345;
        ASSERT_OK_AND_ASSIGN(
            int32_t assigned1,
            index.Assign(hash, [](int32_t bucket) { return bucket == 32767; }, max_buckets));
        EXPECT_EQ(assigned1, 32767);
        ASSERT_OK_AND_ASSIGN(int32_t assigned2,
                             index.Assign(hash, [](int32_t) { return false; }, max_buckets));
        EXPECT_EQ(assigned2, 32767);
    }

    PartitionIndex index({}, {}, std::numeric_limits<int64_t>::max());
    ASSERT_NOK_WITH_MSG(
        index.Assign(
            12345, [](int32_t bucket) { return bucket >= 32768; }, 40000),
        "'dynamic-bucket.max-buckets' must be -1 or between 1 and 32768, but was 40000.");

    PartitionIndex invalid_existing({}, {{32768, 0L}}, std::numeric_limits<int64_t>::max());
    ASSERT_NOK_WITH_MSG(invalid_existing.Assign(
                            12345, [](int32_t) { return false; }, 32768),
                        "Dynamic bucket id must be between 0 and 32767, but was 32768.");

    PartitionIndex empty({}, {}, 100);
    ASSERT_NOK_WITH_MSG(
        empty.Assign(42, [](int32_t) { return false; }, 2), "dynamic-bucket.max-buckets");
    PartitionIndex unbounded({}, {}, 100);
    ASSERT_NOK_WITH_MSG(
        unbounded.Assign(42, [](int32_t) { return false; }, -1), "Too many buckets");

    PartitionIndex loaded({}, {{5, 1L}}, 1);
    ASSERT_OK_AND_ASSIGN(int32_t assigned,
                         loaded.Assign(42, [](int32_t bucket) { return bucket % 3 == 2; }, 2));
    EXPECT_EQ(assigned, 5);
}

TEST(SimpleHashBucketAssignerTest, ValidationAndAssignment) {
    auto pool = GetDefaultPool();
    ASSERT_NOK_WITH_MSG(SimpleHashBucketAssigner::Create(4, 3, 100, 2, pool),
                        "dynamic-bucket.max-buckets");
    ASSERT_NOK_WITH_MSG(SimpleHashBucketAssigner::Create(4, 3, 100, 3, pool),
                        "dynamic-bucket.max-buckets");
    ASSERT_OK(SimpleHashBucketAssigner::Create(4, 3, 100, -1, pool));
    ASSERT_OK(SimpleHashBucketAssigner::Create(4, 3, 100, 4, pool));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<SimpleHashBucketAssigner> assigner,
                         SimpleHashBucketAssigner::Create(1, 0, 100, 4, pool));
    std::map<int32_t, int32_t> counts;
    for (int32_t h = 0; h < 1000; ++h) {
        ASSERT_OK_AND_ASSIGN(int32_t b, assigner->Assign(BinaryRow::EmptyRow(), h));
        counts[b] += 1;
    }
    ASSERT_EQ(counts.size(), 4u);
    for (int32_t b = 0; b < 4; ++b) {
        EXPECT_GT(counts[b], 100);
    }

    ASSERT_OK_AND_ASSIGN(int32_t b0_again, assigner->Assign(BinaryRow::EmptyRow(), 0));
    EXPECT_EQ(b0_again, 0);

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<SimpleHashBucketAssigner> assigner0,
                         SimpleHashBucketAssigner::Create(2, 0, 2, 3, pool));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<SimpleHashBucketAssigner> assigner1,
                         SimpleHashBucketAssigner::Create(2, 1, 2, 3, pool));
    auto expect_assign = [](BucketAssigner* target, const BinaryRow& part, int32_t hash,
                            int32_t expected) {
        ASSERT_OK_AND_ASSIGN(int32_t actual, target->Assign(part, hash));
        EXPECT_EQ(actual, expected);
    };
    expect_assign(assigner0.get(), BinaryRow::EmptyRow(), 0, 0);
    expect_assign(assigner0.get(), BinaryRow::EmptyRow(), 1, 0);
    expect_assign(assigner0.get(), BinaryRow::EmptyRow(), 2, 2);
    expect_assign(assigner1.get(), BinaryRow::EmptyRow(), 0, 1);
    expect_assign(assigner1.get(), BinaryRow::EmptyRow(), 1, 1);
    expect_assign(assigner1.get(), BinaryRow::EmptyRow(), 2, 1);

    for (int32_t max_buckets : {-1, 32768}) {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<SimpleHashBucketAssigner> max_assigner,
                             SimpleHashBucketAssigner::Create(32768, 32767, 1, max_buckets, pool));
        ASSERT_OK_AND_ASSIGN(int32_t b1, max_assigner->Assign(BinaryRow::EmptyRow(), 1));
        ASSERT_OK_AND_ASSIGN(int32_t b2, max_assigner->Assign(BinaryRow::EmptyRow(), 1));
        EXPECT_EQ(b1, 32767);
        EXPECT_EQ(b2, 32767);
    }

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<SimpleHashBucketAssigner> part_assigner,
                         SimpleHashBucketAssigner::Create(1, 0, 5, 2, pool));
    BinaryRow part1 = BinaryRowGenerator::GenerateRow({1}, pool.get());
    BinaryRow part2 = BinaryRowGenerator::GenerateRow({2}, pool.get());
    for (int32_t h = 0; h < 10; ++h) {
        ASSERT_OK(part_assigner->Assign(part1, h));
    }
    std::map<int32_t, int32_t> part2_counts;
    for (int32_t h = 0; h < 10; ++h) {
        ASSERT_OK_AND_ASSIGN(int32_t b, part_assigner->Assign(part2, h));
        part2_counts[b] += 1;
    }
    EXPECT_EQ(part2_counts, (std::map<int32_t, int32_t>{{0, 5}, {1, 5}}));

    BinaryRow mutable_part = BinaryRowGenerator::GenerateRow({10}, pool.get());
    ASSERT_OK(part_assigner->Assign(mutable_part, 100));
    mutable_part.SetInt(0, 20);
    ASSERT_OK(part_assigner->Assign(mutable_part, 200));
    auto partitions = part_assigner->CurrentPartitions();
    EXPECT_EQ(partitions.count(BinaryRowGenerator::GenerateRow({10}, pool.get())), 1u);
    EXPECT_EQ(partitions.count(BinaryRowGenerator::GenerateRow({20}, pool.get())), 1u);

    ASSERT_OK(part_assigner->PrepareCommit(/*commit_identifier=*/0));
    ASSERT_NOK_WITH_MSG(SimpleHashBucketAssigner::Create(0, 0, 10, -1, pool), "num_assigners");
    ASSERT_NOK_WITH_MSG(SimpleHashBucketAssigner::Create(2, -1, 10, -1, pool), "assign_id");
    ASSERT_NOK_WITH_MSG(SimpleHashBucketAssigner::Create(2, 0, 0, -1, pool),
                        "target_bucket_row_number");
    ASSERT_NOK_WITH_MSG(SimpleHashBucketAssigner::Create(2, 0, 10, -1, nullptr), "MemoryPool");
}

TEST_F(DynamicBucketAssignerTest, AssignAndUpperBoundAndDecoupled) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HashBucketAssigner> assigner,
                         CreateAssigner(/*num_channels=*/2, /*num_assigners=*/2, /*assign_id=*/0));
    BinaryRow p1 = PartRow(1);
    BinaryRow p2 = PartRow(2);
    std::vector<int32_t> p1_hashes;
    for (int32_t h = 0; static_cast<int32_t>(p1_hashes.size()) < 6; ++h) {
        if (BucketAssigner::ComputeAssigner(p1.HashCode(), h, 2, 2) == 0) {
            p1_hashes.push_back(h);
        }
    }
    for (int i = 0; i < 5; ++i) {
        ASSERT_OK_AND_ASSIGN(int32_t b, assigner->Assign(p1, p1_hashes[i]));
        EXPECT_EQ(b, 0);
    }
    ASSERT_OK_AND_ASSIGN(int32_t overflow_b, assigner->Assign(p1, p1_hashes[5]));
    EXPECT_EQ(overflow_b, 2);
    ASSERT_OK_AND_ASSIGN(int32_t repeat_b, assigner->Assign(p1, p1_hashes[2]));
    EXPECT_EQ(repeat_b, 0);

    int32_t wrong_hash = 0;
    while (BucketAssigner::ComputeAssigner(p1.HashCode(), wrong_hash, 2, 2) == 0) {
        ++wrong_hash;
    }
    ASSERT_NOK_WITH_MSG(assigner->Assign(p1, wrong_hash), "record assign id");

    int32_t p2_hash = 0;
    while (BucketAssigner::ComputeAssigner(p2.HashCode(), p2_hash, 2, 2) != 0) {
        ++p2_hash;
    }
    ASSERT_OK_AND_ASSIGN(int32_t p2_bucket, assigner->Assign(p2, p2_hash));
    EXPECT_EQ(p2_bucket, 0);

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<HashBucketAssigner> bucketless,
        CreateAssigner(/*num_channels=*/3, /*num_assigners=*/3, /*assign_id=*/2, 5, 1));
    BinaryRow p9 = PartRow(9);
    int32_t p9_hash = 0;
    while (BucketAssigner::ComputeAssigner(p9.HashCode(), p9_hash, 3, 3) != 2) {
        ++p9_hash;
    }
    ASSERT_NOK_WITH_MSG(bucketless->Assign(p9, p9_hash), "dynamic-bucket.max-buckets");

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<HashBucketAssigner> bounded,
        CreateAssigner(/*num_channels=*/1, /*num_assigners=*/1, /*assign_id=*/0, 5, 4));
    std::map<int32_t, int32_t> part1_counts;
    for (int32_t h = 0; h < 20; ++h) {
        ASSERT_OK_AND_ASSIGN(int32_t b, bounded->Assign(p1, h));
        part1_counts[b] += 1;
    }
    EXPECT_EQ(part1_counts, (std::map<int32_t, int32_t>{{0, 5}, {1, 5}, {2, 5}, {3, 5}}));
    std::map<int32_t, int32_t> part2_counts;
    for (int32_t h = 0; h < 20; ++h) {
        ASSERT_OK_AND_ASSIGN(int32_t b, bounded->Assign(p2, h));
        part2_counts[b] += 1;
    }
    EXPECT_EQ(part2_counts, (std::map<int32_t, int32_t>{{0, 5}, {1, 5}, {2, 5}, {3, 5}}));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HashBucketAssigner> decoupled1,
                         CreateAssigner(/*num_channels=*/3, /*num_assigners=*/2, /*assign_id=*/1));
    std::vector<int32_t> decoupled_hashes;
    for (int32_t h = 0; static_cast<int32_t>(decoupled_hashes.size()) < 6; ++h) {
        if (BucketAssigner::ComputeAssigner(p1.HashCode(), h, 3, 2) == 1) {
            decoupled_hashes.push_back(h);
        }
    }
    for (int i = 0; i < 5; ++i) {
        ASSERT_OK_AND_ASSIGN(int32_t b, decoupled1->Assign(p1, decoupled_hashes[i]));
        EXPECT_EQ(b, 1);
    }
    ASSERT_OK_AND_ASSIGN(int32_t decoupled_overflow, decoupled1->Assign(p1, decoupled_hashes[5]));
    EXPECT_EQ(decoupled_overflow, 3);

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<HashBucketAssigner> copy_assigner,
        CreateAssigner(/*num_channels=*/1, /*num_assigners=*/1, /*assign_id=*/0, 5, 2));
    BinaryRow mutable_part = PartRow(10);
    ASSERT_OK(copy_assigner->Assign(mutable_part, 0));
    mutable_part.SetInt(0, 20);
    ASSERT_OK(copy_assigner->Assign(mutable_part, 1));
    auto current_parts = copy_assigner->CurrentPartitions();
    EXPECT_EQ(current_parts.count(PartRow(10)), 1u);
    EXPECT_EQ(current_parts.count(PartRow(20)), 1u);

    EXPECT_EQ(BucketAssigner::ComputeAssigner(std::numeric_limits<int32_t>::min(),
                                              std::numeric_limits<int32_t>::min(), 3, 2),
              (std::abs(static_cast<int64_t>(std::numeric_limits<int32_t>::min() % 3)) +
               std::abs(static_cast<int64_t>(std::numeric_limits<int32_t>::min() % 2))) %
                  3);
    EXPECT_GE(BucketAssigner::ComputeHashKey(std::numeric_limits<int32_t>::min(), -1, 3, 2), 0);

    ASSERT_NOK_WITH_MSG(
        HashBucketAssigner::Create(nullptr, commit_user_, index_handler_, 1, 1, 0, 5, -1, pool_),
        "SnapshotManager");
    ASSERT_NOK_WITH_MSG(
        HashBucketAssigner::Create(snapshot_manager_, commit_user_, nullptr, 1, 1, 0, 5, -1, pool_),
        "IndexFileHandler");
    ASSERT_NOK_WITH_MSG(HashBucketAssigner::Create(snapshot_manager_, commit_user_, index_handler_,
                                                   1, 1, 0, 5, -1, nullptr),
                        "MemoryPool");
    ASSERT_NOK_WITH_MSG(CreateAssigner(0, 1, 0), "num_channels");
    ASSERT_NOK_WITH_MSG(CreateAssigner(1, 0, 0), "num_assigners");
    ASSERT_NOK_WITH_MSG(CreateAssigner(1, 1, 1), "assign_id");
    ASSERT_NOK_WITH_MSG(CreateAssigner(1, 1, 0, 0, -1), "target_bucket_row_number");
}

TEST_F(DynamicBucketAssignerTest, AssignRestoreAndPartitionEviction) {
    BinaryRow p1 = PartRow(1);
    BinaryRow p2 = PartRow(2);

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HashIndexFile> h0, index_handler_->HashIndex(p1, 0));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<IndexFileMeta> f0, h0->Write({10, 20, 30}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HashIndexFile> h1, index_handler_->HashIndex(p1, 1));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<IndexFileMeta> f1, h1->Write({40, 50}));
    ASSERT_OK(commit_->Commit(
        {MakeHashIndexCommitMessage(p1, 0, f0), MakeHashIndexCommitMessage(p1, 1, f1)},
        /*commit_identifier=*/0));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HashBucketAssigner> assigner,
                         CreateAssigner(/*num_channels=*/1, /*num_assigners=*/1, /*assign_id=*/0,
                                        /*target_rows=*/3, /*max_buckets=*/-1));
    ASSERT_OK_AND_ASSIGN(int32_t r10, assigner->Assign(p1, 10));
    EXPECT_EQ(r10, 0);
    ASSERT_OK_AND_ASSIGN(int32_t r40, assigner->Assign(p1, 40));
    EXPECT_EQ(r40, 1);
    ASSERT_OK_AND_ASSIGN(int32_t r60, assigner->Assign(p1, 60));
    EXPECT_EQ(r60, 1);
    ASSERT_OK_AND_ASSIGN(int32_t r70, assigner->Assign(p1, 70));
    EXPECT_EQ(r70, 2);

    ASSERT_OK(assigner->Assign(p2, 100));
    ASSERT_OK(assigner->PrepareCommit(/*commit_identifier=*/1));
    EXPECT_EQ(assigner->CurrentPartitions().size(), 2u);

    ASSERT_OK(assigner->Assign(p1, 10));
    ASSERT_OK(assigner->PrepareCommit(/*commit_identifier=*/2));
    EXPECT_EQ(assigner->CurrentPartitions().size(), 2u);

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HashIndexFile> h2, index_handler_->HashIndex(p2, 0));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<IndexFileMeta> f2, h2->Write({100}));
    ASSERT_OK(commit_->Commit({MakeHashIndexCommitMessage(p2, 0, f2)}, /*commit_identifier=*/1));
    ASSERT_OK(assigner->PrepareCommit(/*commit_identifier=*/3));
    EXPECT_EQ(assigner->CurrentPartitions().size(), 1u);
    EXPECT_EQ(assigner->CurrentPartitions().count(p1), 1u);

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HashIndexFile> p3_h0,
                         index_handler_->HashIndex(PartRow(3), 0));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<IndexFileMeta> p3_f0, p3_h0->Write({2, 5}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HashIndexFile> p3_h2,
                         index_handler_->HashIndex(PartRow(3), 2));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<IndexFileMeta> p3_f2, p3_h2->Write({4, 7}));
    ASSERT_OK(commit_->Commit({MakeHashIndexCommitMessage(PartRow(3), 0, p3_f0),
                               MakeHashIndexCommitMessage(PartRow(3), 2, p3_f2)},
                              /*commit_identifier=*/2));

    BinaryRow p3 = PartRow(3);
    int32_t p3_assign0 = BucketAssigner::ComputeAssigner(p3.HashCode(), 2, 3, 3);
    int32_t p3_assign2 = BucketAssigner::ComputeAssigner(p3.HashCode(), 4, 3, 3);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HashBucketAssigner> bounded_restore0,
                         CreateAssigner(/*num_channels=*/3, /*num_assigners=*/3, p3_assign0, 3, 1));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HashBucketAssigner> bounded_restore2,
                         CreateAssigner(/*num_channels=*/3, /*num_assigners=*/3, p3_assign2, 3, 1));
    ASSERT_OK_AND_ASSIGN(int32_t br0, bounded_restore0->Assign(p3, 2));
    EXPECT_EQ(br0, 0);
    ASSERT_OK_AND_ASSIGN(int32_t br2, bounded_restore2->Assign(p3, 4));
    EXPECT_EQ(br2, 2);
}

TEST_F(DynamicBucketAssignerTest, DynamicBucketIndexMaintainerLifecycle) {
    DynamicBucketIndexMaintainer::Factory factory(index_handler_);
    BinaryRow p1 = PartRow(1);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<DynamicBucketIndexMaintainer> maintainer,
                         factory.Create(p1, /*bucket=*/0, /*restored_file=*/nullptr));
    EXPECT_TRUE(maintainer->IsEmpty());
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<IndexFileMeta>> empty_commit,
                         maintainer->PrepareCommit());
    EXPECT_TRUE(empty_commit.empty());

    maintainer->NotifyNewHash(111);
    maintainer->NotifyNewHash(222);
    maintainer->NotifyNewHash(111);
    EXPECT_EQ(maintainer->Size(), 2u);

    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<IndexFileMeta>> first_commit,
                         maintainer->PrepareCommit());
    ASSERT_EQ(first_commit.size(), 1u);
    EXPECT_EQ(first_commit[0]->RowCount(), 2);

    maintainer->NotifyNewHashes({111, 222});
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<IndexFileMeta>> noop_commit,
                         maintainer->PrepareCommit());
    EXPECT_TRUE(noop_commit.empty());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<DynamicBucketIndexMaintainer> restored,
                         factory.Create(p1, /*bucket=*/0, first_commit[0]));
    EXPECT_EQ(restored->Size(), 2u);
    restored->NotifyNewHash(222);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<IndexFileMeta>> restored_noop,
                         restored->PrepareCommit());
    EXPECT_TRUE(restored_noop.empty());

    restored->NotifyNewHash(333);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<IndexFileMeta>> second_commit,
                         restored->PrepareCommit());
    ASSERT_EQ(second_commit.size(), 1u);
    EXPECT_EQ(second_commit[0]->RowCount(), 3);

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HashIndexFile> hash_file,
                         index_handler_->HashIndex(p1, 0));
    ASSERT_OK_AND_ASSIGN(std::vector<int32_t> persisted, hash_file->Read(second_commit[0]));
    std::set<int32_t> persisted_set(persisted.begin(), persisted.end());
    EXPECT_EQ(persisted_set, (std::set<int32_t>{111, 222, 333}));

    hash_file->Delete(second_commit[0]);
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<IndexFileMeta>> idle_commit,
                         restored->PrepareCommit(/*check_previous_file_exists=*/false));
    EXPECT_TRUE(idle_commit.empty());
    ASSERT_NOK_WITH_MSG(restored->PrepareCommit(/*check_previous_file_exists=*/true),
                        "Previously prepared dynamic-bucket HASH index file");
}

}  // namespace paimon::test
