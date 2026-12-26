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

#include "paimon/table/source/hybrid_search_builder.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <limits>
#include <mutex>
#include <utility>

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "gtest/gtest.h"
#include "paimon/catalog/catalog.h"
#include "paimon/catalog/table.h"
#include "paimon/commit_context.h"
#include "paimon/common/global_index/scored_global_index_result_utils.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/core/global_index/centroid_index_meta.h"
#include "paimon/core/global_index/global_index_scan_impl.h"
#include "paimon/core/global_index/indexed_split_impl.h"
#include "paimon/core/index/data_evolution_index_source_meta.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/table/sink/commit_message_impl.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/core/table/source/index_full_text_search_split_impl.h"
#include "paimon/core/table/source/table_search_context.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/core/utils/tag_manager.h"
#include "paimon/defs.h"
#include "paimon/executor.h"
#include "paimon/factories/factory.h"
#include "paimon/file_store_commit.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/global_index/global_index_scan.h"
#include "paimon/global_index/global_index_write_task.h"
#include "paimon/global_index/global_indexer.h"
#include "paimon/global_index/global_indexer_factory.h"
#include "paimon/predicate/full_text_match.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/scan_context.h"
#include "paimon/table/source/full_text_search_builder.h"
#include "paimon/table/source/table_scan.h"
#include "paimon/table/source/vector_search_builder.h"
#include "paimon/testing/mock/mock_global_index_reader.h"
#include "paimon/testing/utils/binary_row_generator.h"
#include "paimon/testing/utils/deletion_vector_test_helper.h"
#include "paimon/testing/utils/test_helper.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {
namespace {
using RankerType = HybridSearchRanker::Type;
using Rows = std::vector<std::pair<int64_t, float>>;
constexpr auto kInnerProduct = VectorSearch::DistanceType::INNER_PRODUCT;
constexpr auto kEuclidean = VectorSearch::DistanceType::EUCLIDEAN;
constexpr auto kCosine = VectorSearch::DistanceType::COSINE;
const std::map<std::string, std::string> kAscending = {{"order", "ascending"}};
const std::map<std::string, std::string> kOutOfRange = {{"test.out-of-range", "true"}};
constexpr char kRequireConcurrentShards[] = "test.require-concurrent-vector-shards";

Rows ToRows(const ScoredGlobalIndexResult& result) {
    auto iter = result.CreateScoredIterator().value();
    Rows rows;
    while (iter->HasNext()) {
        rows.push_back(iter->NextWithScore());
    }
    return rows;
}

class VectorSearchBarrier {
 public:
    Status WaitForBothShards() {
        std::unique_lock<std::mutex> lock(mutex_);
        ++started_;
        ready_.notify_all();
        if (!ready_.wait_for(lock, std::chrono::seconds(5), [this] { return started_ >= 2; })) {
            return Status::Invalid("Expected two concurrent vector shard searches");
        }
        return Status::OK();
    }

 private:
    std::mutex mutex_;
    std::condition_variable ready_;
    int32_t started_ = 0;
};

class TestRouteReader : public MockGlobalIndexReader {
 public:
    TestRouteReader(const std::shared_ptr<Bytes>& values,
                    const std::shared_ptr<VectorSearchBarrier>& barrier)
        : values_(values), barrier_(barrier) {
        std::vector<int64_t> matches;
        for (size_t i = 0; i < values_->size(); ++i) {
            if ((*values_)[i]) {
                matches.push_back(i);
            }
        }
        SetDefaultResult(matches);
    }

    Result<std::shared_ptr<ScoredGlobalIndexResult>> VisitVectorSearch(
        const std::shared_ptr<VectorSearch>& search) override {
        const bool valid_vec = search->field_name == "vec" && search->query.size() == 1;
        const bool valid_fixed = search->field_name == "fixed_vec" && search->query.size() == 2;
        if (!valid_vec && !valid_fixed) {
            return Status::Invalid("Unexpected vector query");
        }
        if (barrier_) {
            PAIMON_RETURN_NOT_OK(barrier_->WaitForBothShards());
        }
        if (search->options == kOutOfRange) {
            return ScoredGlobalIndexResultUtils::FromRows(
                {{static_cast<int64_t>(values_->size()), 1.0f}}, search->limit);
        }
        float scale = search->query.front();
        if (search->options == kAscending) {
            scale = -scale;
        }
        return Hits(search->limit, scale, search->pre_filter);
    }

    Result<std::shared_ptr<ScoredGlobalIndexResult>> VisitFullTextSearch(
        const std::shared_ptr<FullTextSearch>& search) override {
        if (search->field_name != "content" || search->query != "lake") {
            return Status::Invalid("Unexpected full-text query");
        }
        return Hits(search->limit, 1, [&](int64_t id) {
            return !search->include_row_ids || search->include_row_ids->Contains(id);
        });
    }

 private:
    Result<std::shared_ptr<ScoredGlobalIndexResult>> Hits(
        int32_t limit, float scale, const VectorSearch::PreFilter& include) const {
        Rows rows;
        for (int64_t i = 0; i < static_cast<int64_t>(values_->size()); ++i) {
            if (!include || include(i)) {
                rows.emplace_back(i, scale * (*values_)[i]);
            }
        }
        return ScoredGlobalIndexResultUtils::FromRows(std::move(rows), limit);
    }
    std::shared_ptr<Bytes> values_;
    std::shared_ptr<VectorSearchBarrier> barrier_;
};

class TestRouteIndexer : public GlobalIndexer {
 public:
    TestRouteIndexer(bool vector, bool full_text, std::shared_ptr<VectorSearchBarrier> barrier)
        : vector_(vector), full_text_(full_text), barrier_(std::move(barrier)) {}
    bool SupportsFullTextSearch() const override {
        return full_text_;
    }
    bool SupportsVectorSearch() const override {
        return vector_;
    }

    Result<std::optional<std::vector<std::string>>> GetExtraFieldNames() const override {
        return std::optional<std::vector<std::string>>();
    }
    Result<std::shared_ptr<GlobalIndexWriter>> CreateWriter(
        const std::string&, ::ArrowSchema*, const std::shared_ptr<GlobalIndexFileWriter>&,
        const std::shared_ptr<MemoryPool>&) const override {
        return Status::NotImplemented("test uses index metadata");
    }
    Result<std::shared_ptr<GlobalIndexReader>> CreateReader(
        ::ArrowSchema*, const std::shared_ptr<GlobalIndexFileReader>&,
        const std::vector<GlobalIndexIOMeta>& files, int64_t count,
        const std::optional<std::vector<Range>>&,
        const std::shared_ptr<MemoryPool>&) const override {
        if (files.size() == 1 && !files[0].metadata) {
            return std::make_shared<MockGlobalIndexReader>();
        }
        if (files.size() != 1 || static_cast<int64_t>(files[0].metadata->size()) != count) {
            return Status::Invalid("Expected one index with a byte for every row");
        }
        return std::make_shared<TestRouteReader>(files[0].metadata, barrier_);
    }

 private:
    bool vector_;
    bool full_text_;
    std::shared_ptr<VectorSearchBarrier> barrier_;
};

class TestVectorRouteFactory : public GlobalIndexerFactory {
 public:
    const char* Identifier() const override {
        return "hybrid-vector-test-global";
    }
    Result<std::unique_ptr<GlobalIndexer>> Create(
        const std::map<std::string, std::string>& options) const override {
        auto barrier = options.count(kRequireConcurrentShards)
                           ? std::make_shared<VectorSearchBarrier>()
                           : nullptr;
        return std::make_unique<TestRouteIndexer>(true, false, std::move(barrier));
    }
};
REGISTER_PAIMON_FACTORY(TestVectorRouteFactory);

class TestFullTextRouteFactory : public GlobalIndexerFactory {
 public:
    const char* Identifier() const override {
        return "hybrid-text-test-global";
    }
    Result<std::unique_ptr<GlobalIndexer>> Create(
        const std::map<std::string, std::string>&) const override {
        return std::make_unique<TestRouteIndexer>(false, true, nullptr);
    }
};
REGISTER_PAIMON_FACTORY(TestFullTextRouteFactory);

class TestRouteFilterFactory : public GlobalIndexerFactory {
 public:
    const char* Identifier() const override {
        return "hybrid-filter-test-global";
    }
    Result<std::unique_ptr<GlobalIndexer>> Create(
        const std::map<std::string, std::string>&) const override {
        return std::make_unique<TestRouteIndexer>(false, false, nullptr);
    }
};
REGISTER_PAIMON_FACTORY(TestRouteFilterFactory);

class CommitOnManifestOpen : public LocalFileSystem {
 public:
    CommitOnManifestOpen(std::string manifest, std::function<Status()> commit)
        : manifest_(std::move(manifest)), commit_(std::move(commit)) {}
    Result<std::unique_ptr<InputStream>> Open(const std::string& path) const override {
        if (PathUtil::GetName(path) == manifest_ && !committed_.exchange(true)) {
            PAIMON_RETURN_NOT_OK(commit_());
        }
        return LocalFileSystem::Open(path);
    }

 private:
    std::string manifest_;
    std::function<Status()> commit_;
    mutable std::atomic<bool> committed_{false};
};

class HybridSearchBuilderTest : public ::testing::Test {
 protected:
    void SetUp() override {
        dir_ = UniqueTestDirectory::Create("local");
        ASSERT_TRUE(dir_);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Catalog> catalog, Catalog::Create(dir_->Str(), {}));
        ASSERT_OK(catalog->CreateDatabase("db", {}, false));
        auto schema = arrow::schema(
            {arrow::field("p", arrow::int32()), arrow::field("vec", arrow::list(arrow::float32())),
             arrow::field("content", arrow::utf8()), arrow::field("id", arrow::int32())});
        row_type_ = arrow::struct_(schema->fields());
        ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
        Identifier name("db", "hybrid");
        ASSERT_OK(catalog->CreateTable(name, &c_schema, {"p"}, {},
                                       {{Options::FILE_FORMAT, "parquet"},
                                        {Options::DATA_EVOLUTION_ENABLED, "true"},
                                        {Options::ROW_TRACKING_ENABLED, "true"},
                                        {Options::GLOBAL_INDEX_THREAD_NUM, "2"}},
                                       false));
        ASSERT_OK_AND_ASSIGN(table_, catalog->GetTable(name));
        path_ = table_->GetRootPath();
    }

    Result<std::vector<std::shared_ptr<CommitMessage>>> WriteRows(
        int32_t partition, const std::string& rows, const std::string& branch = "main") const {
        std::map<std::string, std::string> options;
        if (branch != "main") {
            options[Options::BRANCH] = branch;
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TestHelper> writer,
                               TestHelper::Create(path_, options, false));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<RecordBatch> batch,
                               TestHelper::MakeRecordBatch(
                                   row_type_, rows, {{"p", std::to_string(partition)}}, 0, {}));
        return writer->WriteAndCommit(std::move(batch), partition, std::nullopt);
    }

    Status CommitDeletionVector(const std::shared_ptr<CommitMessage>& data_msg,
                                const std::vector<int64_t>& deleted_positions) const {
        auto impl = std::dynamic_pointer_cast<CommitMessageImpl>(data_msg);
        if (!impl || impl->GetNewFilesIncrement().NewFiles().empty()) {
            return Status::Invalid("Expected a data commit message with at least one file");
        }
        const std::string& file_name = impl->GetNewFilesIncrement().NewFiles().front()->file_name;
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CommitMessage> dv_msg,
                               DeletionVectorTestHelper::CreateDeletionVectorCommitMessage(
                                   dir_->GetFileSystem(), path_, "parquet", data_msg,
                                   {{file_name, deleted_positions}}, GetDefaultPool()));
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<CommitContext> context,
                               CommitContextBuilder(path_, "hybrid-test").Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileStoreCommit> commit,
                               FileStoreCommit::Create(std::move(context)));
        return commit->Commit({dv_msg});
    }

    Status CommitIndexes(int32_t partition, int64_t start, const std::string& vectors,
                         const std::string& text, const std::string& matches,
                         std::vector<std::shared_ptr<IndexFileMeta>> files = {},
                         const std::string& branch = "main") const {
        for (const auto& [field, values] :
             std::map<int32_t, std::string>{{1, vectors}, {2, text}, {3, matches}}) {
            if (values.empty()) {
                continue;
            }
            int64_t count = values.size();
            GlobalIndexMeta meta(start, start + count - 1, field, std::nullopt,
                                 std::make_shared<Bytes>(values, GetDefaultPool().get()));
            const char* index_type = field == 1
                                         ? "hybrid-vector-test"
                                         : (field == 2 ? "hybrid-text-test" : "hybrid-filter-test");
            files.push_back(std::make_shared<IndexFileMeta>(
                index_type, fmt::format("shard-{}-{}.index", field, start), count, count,
                std::nullopt, std::nullopt, meta));
        }
        BinaryRow part = BinaryRowGenerator::GenerateRow({partition}, GetDefaultPool().get());
        auto message = std::make_shared<CommitMessageImpl>(
            part, 0, std::nullopt, DataIncrement(std::move(files)), CompactIncrement({}, {}, {}));
        CommitContextBuilder builder(path_, "hybrid-test");
        if (branch != "main") {
            builder.AddOption(Options::BRANCH, branch);
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<CommitContext> context, builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileStoreCommit> commit,
                               FileStoreCommit::Create(std::move(context)));
        return commit->Commit({message});
    }

    Result<std::vector<std::string>> CommitScalarIndexes(const std::vector<const char*>& fields,
                                                         const std::string& index_type,
                                                         const Range& range) const {
        ScanContextBuilder scan_builder(path_);
        scan_builder.WithFileSystem(dir_->GetFileSystem());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ScanContext> scan_ctx, scan_builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableScan> table_scan,
                               TableScan::Create(std::move(scan_ctx)));
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Plan> data_plan, table_scan->CreatePlan());
        if (data_plan->Splits().size() != 1u) {
            return Status::Invalid("Expected a single data split");
        }
        auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(data_plan->Splits()[0]);
        if (!data_split) {
            return Status::Invalid("Expected DataSplitImpl");
        }
        auto indexed_split =
            std::make_shared<IndexedSplitImpl>(data_split, std::vector<Range>({range}));
        std::vector<std::string> committed_files;
        for (const char* field_name : fields) {
            PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<CommitMessage> idx_msg,
                                   GlobalIndexWriteTask::WriteIndex(
                                       path_, field_name, index_type, indexed_split, {},
                                       std::nullopt, GetDefaultPool(), dir_->GetFileSystem()));
            auto impl = std::dynamic_pointer_cast<CommitMessageImpl>(idx_msg);
            if (impl) {
                for (const auto& index_file : impl->GetNewFilesIncrement().NewIndexFiles()) {
                    committed_files.push_back(index_file->FileName());
                }
            }
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<CommitContext> commit_ctx,
                                   CommitContextBuilder(path_, "scalar-index-test").Finish());
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileStoreCommit> commit,
                                   FileStoreCommit::Create(std::move(commit_ctx)));
            PAIMON_RETURN_NOT_OK(commit->Commit({idx_msg}));
        }
        return committed_files;
    }

    Result<std::vector<std::string>> CommitBTreeIndexes(const std::vector<const char*>& fields,
                                                        const Range& range) const {
        return CommitScalarIndexes(fields, "btree", range);
    }

    std::unique_ptr<UniqueTestDirectory> dir_;
    std::shared_ptr<arrow::DataType> row_type_;
    std::shared_ptr<Table> table_;
    std::string path_;
};

TEST_F(HybridSearchBuilderTest, FiltersOptionsAndLimitsReachBothRoutes) {
    ASSERT_OK(
        WriteRows(1, R"([[1,[9],"lake",0],[1,[2],"lake",42],[1,[6],"lake",42],[1,[7],"lake",0]])"));
    ASSERT_OK(WriteRows(2, R"([[2,[7],"lake",42],[2,[1],"lake",42]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9, 2, 6, 7}, {9, 6, 8, 4}, {0, 1, 1, 0}));
    ASSERT_OK(CommitIndexes(2, 4, {7, 1}, {12, 15}, {1, 1}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HybridSearchBuilder> search,
                         table_->NewHybridSearchBuilder());
    search->WithPartitionFilter({{{"p", "1"}}, {{"p", "2"}}})
        .WithPartitionFilter({{{"p", "1"}}})
        .WithPartitionFilter({})
        .WithFilter(PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(42)))
        .AddVectorRoute("vec", {1}, kInnerProduct, 1, 2, kAscending)
        .AddFullTextRoute("content", "lake", 1, 1.5f)
        .WithRanker(RankerType::WEIGHTED_SCORE)
        .SetLimit(2);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hits, search->ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2}, {2, 1.5f}}));
    auto partition_filter = PredicateBuilder::GreaterThan(0, "p", FieldType::INT, Literal(0));
    ASSERT_OK_AND_ASSIGN(hits, search->WithFilter(partition_filter).ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2}, {2, 1.5f}}));
    search->SetLimit(1).WithRanker(RankerType::MRR);
    ASSERT_OK_AND_ASSIGN(hits, search->ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2}}));
    ASSERT_OK_AND_ASSIGN(
        hits, search->WithFilter(PredicateBuilder::Equal(0, "p", FieldType::INT, Literal(2)))
                  .ExecuteLocal());
    ASSERT_TRUE(ToRows(*hits).empty());

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> p1_and_id,
        PredicateBuilder::And({PredicateBuilder::Equal(0, "p", FieldType::INT, Literal(1)),
                               PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(42))}));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> p2_and_id,
        PredicateBuilder::And({PredicateBuilder::Equal(0, "p", FieldType::INT, Literal(2)),
                               PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(42))}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_both_partitions,
                         PredicateBuilder::Or({p1_and_id, p2_and_id}));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> or_one_partition,
        PredicateBuilder::Or(
            {p1_and_id, PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(42))}));
    for (const auto& or_filter : {or_both_partitions, or_one_partition}) {
        VectorSearchBuilder or_search(path_);
        ASSERT_OK_AND_ASSIGN(
            hits, or_search.WithFilter(or_filter)
                      .SetOptions({{Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, "true"}})
                      .SetQuery("vec", {1}, kInnerProduct)
                      .SetLimit(2)
                      .ExecuteLocal());
        ASSERT_EQ(ToRows(*hits), Rows({{2, 6}, {4, 7}}));
    }

    ASSERT_OK(WriteRows(3, R"([[3,[9],"lake",42]])"));
    GlobalIndexMeta bad_p3_meta(
        6, 6, 1, std::nullopt,
        std::make_shared<Bytes>(std::string({1, 2}), GetDefaultPool().get()));
    auto bad_p3_shard = std::make_shared<IndexFileMeta>("hybrid-vector-test", "bad-p3.index", 1, 1,
                                                        std::nullopt, std::nullopt, bad_p3_meta);
    GlobalIndexMeta bad_p3_text_meta(
        6, 6, 2, std::nullopt,
        std::make_shared<Bytes>(std::string({1, 2}), GetDefaultPool().get()));
    auto bad_p3_text_shard =
        std::make_shared<IndexFileMeta>("hybrid-text-test", "bad-p3-text.index", 1, 1, std::nullopt,
                                        std::nullopt, bad_p3_text_meta);
    ASSERT_OK(CommitIndexes(3, 6, {}, {}, {1}, {bad_p3_shard, bad_p3_text_shard}));
    ASSERT_OK_AND_ASSIGN(hits,
                         VectorSearchBuilder(path_)
                             .WithFilter(or_both_partitions)
                             .SetOptions({{Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, "true"}})
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(2)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{2, 6}, {4, 7}}));
    ASSERT_NOK_WITH_MSG(VectorSearchBuilder(path_)
                            .WithFilter(or_one_partition)
                            .SetOptions({{Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, "true"}})
                            .SetQuery("vec", {1}, kInnerProduct)
                            .SetLimit(2)
                            .ExecuteLocal(),
                        "over rows [6, 6]: Expected one index");
    ASSERT_OK_AND_ASSIGN(hits, FullTextSearchBuilder(path_)
                                   .WithFilter(or_both_partitions)
                                   .AddOption(Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, "true")
                                   .SetQuery("content", "lake")
                                   .SetLimit(2)
                                   .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{4, 12}, {5, 15}}));
    ASSERT_NOK_WITH_MSG(FullTextSearchBuilder(path_)
                            .WithFilter(or_one_partition)
                            .AddOption(Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, "true")
                            .SetQuery("content", "lake")
                            .SetLimit(2)
                            .ExecuteLocal(),
                        "Expected one index");

    VectorSearchBuilder system_field_search(path_);
    ASSERT_NOK_WITH_MSG(system_field_search
                            .WithFilter(PredicateBuilder::Equal(0, "_ROW_ID", FieldType::BIGINT,
                                                                Literal(static_cast<int64_t>(0))))
                            .SetQuery("vec", {1}, kInnerProduct)
                            .SetLimit(1)
                            .ExecuteLocal(),
                        "Predicate on system field '_ROW_ID' are not supported");
}

TEST_F(HybridSearchBuilderTest, SkipsDeclinedVectorShardsAndReportsFailures) {
    ASSERT_OK(WriteRows(1, R"([[1,null,"lake",0],[1,[8],"sand",1],[1,[2],"sand",2]])"));
    GlobalIndexMeta meta(0, 0, 1, std::nullopt, nullptr);
    auto shard = std::make_shared<IndexFileMeta>("hybrid-vector-test", "no-vector.index", 1, 1,
                                                 std::nullopt, std::nullopt, meta);
    ASSERT_OK(CommitIndexes(1, 0, {}, {7}, {}, {shard}));
    HybridSearchBuilder hybrid(path_);
    hybrid.AddVectorRoute("vec", {1}, kInnerProduct, 1, 2)
        .AddFullTextRoute("content", "lake", 1)
        .WithRanker(RankerType::MRR)
        .SetLimit(2);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hits, hybrid.ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{0, 1}}));

    ASSERT_OK(CommitIndexes(1, 1, {8}, {}, {}));
    ASSERT_OK_AND_ASSIGN(hits, hybrid.ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{0, 1}, {1, 2}}));
    ASSERT_NOK_WITH_MSG(
        hybrid.AddVectorRoute("vec", {1, 2}, kInnerProduct, 1).ExecuteLocal(),
        "Hybrid vector route 3 on 'vec': Vector search of 'vec' in snapshot 3 over rows [1, 1]: "
        "Unexpected vector query");

    GlobalIndexMeta invalid_meta(
        2, 2, 1, std::nullopt,
        std::make_shared<Bytes>(std::string({1, 2}), GetDefaultPool().get()));
    auto invalid_shard =
        std::make_shared<IndexFileMeta>("hybrid-vector-test", "unreadable-vector.index", 1, 1,
                                        std::nullopt, std::nullopt, std::move(invalid_meta));
    ASSERT_OK(CommitIndexes(1, 2, {}, {}, {}, {invalid_shard}));
    VectorSearchBuilder vector(path_);
    vector.SetOptions({{Options::GLOBAL_INDEX_THREAD_NUM, "3"}})
        .SetQuery("vec", {1}, kInnerProduct)
        .SetLimit(1);
    ASSERT_NOK_WITH_MSG(
        vector.ExecuteLocal(),
        "Opening vector shard for 'vec' in snapshot 4 over rows [2, 2]: Expected one index");

    ASSERT_OK(WriteRows(2, R"([[2,[4],"lake",3]])"));
    ASSERT_OK_AND_ASSIGN(
        GlobalIndexIOMeta centroid_io,
        CentroidIndexMeta::Shard(GlobalIndexIOMeta("centroid.index", 1, 1, nullptr),
                                 /*centroid=*/0, /*row_id_offset=*/0, /*row_range_size=*/1,
                                 GetDefaultPool()));
    GlobalIndexMeta centroid_meta(3, 3, 1, std::nullopt, centroid_io.metadata);
    auto centroid_shard = std::make_shared<IndexFileMeta>(
        "hybrid-vector-test", "centroid.index", 1, 1, std::nullopt, std::nullopt, centroid_meta);
    ASSERT_OK(CommitIndexes(2, 3, {}, {}, {}, {centroid_shard}));
    ASSERT_NOK_WITH_MSG(VectorSearchBuilder(path_)
                            .WithPartitionFilter({{{"p", "2"}}})
                            .SetQuery("vec", {1}, kInnerProduct)
                            .SetLimit(1)
                            .ExecuteLocal(),
                        "Use centroid routing to open this index");

#ifndef PAIMON_ENABLE_LUMINA
    GlobalIndexMeta lumina_meta(0, 0, 1, std::nullopt, nullptr);
    auto lumina_shard = std::make_shared<IndexFileMeta>("lumina", "vec.lumina", 1, 1, std::nullopt,
                                                        std::nullopt, std::move(lumina_meta));
    ASSERT_OK(CommitIndexes(1, 0, {}, {}, {}, {lumina_shard}));
    ASSERT_NOK_WITH_MSG(VectorSearchBuilder(path_)
                            .WithPartitionFilter({{{"p", "1"}}})
                            .SetQuery("vec", {1}, kInnerProduct)
                            .SetLimit(1)
                            .ExecuteLocal(),
                        "cannot search the lumina index without its global indexer");
#endif
}

TEST_F(HybridSearchBuilderTest, SearchesVectorShardsConcurrently) {
    ASSERT_OK(WriteRows(1, R"([[1,[9],"lake",42],[1,[1],"sand",1],[1,[5],"lake",2]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9}, {}, {}));
    ASSERT_OK(CommitIndexes(1, 1, {1}, {}, {}));
    ASSERT_OK(CommitIndexes(1, 2, {5}, {}, {}));
    VectorSearchBuilder vector(path_);
    vector.SetOptions({{kRequireConcurrentShards, "true"}})
        .SetQuery("vec", {1}, kInnerProduct)
        .SetLimit(2);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hits, vector.ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{0, 9}, {2, 5}}));
    HybridSearchBuilder hybrid(path_);
    ASSERT_OK_AND_ASSIGN(hits, hybrid.SetOptions({{kRequireConcurrentShards, "true"}})
                                   .AddVectorRoute("vec", {1}, kInnerProduct, 2)
                                   .SetLimit(2)
                                   .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{0, 1.0f / 61}, {2, 1.0f / 62}}));
}

TEST_F(HybridSearchBuilderTest, PostFiltersVectorCandidatesWithinEachShard) {
    ASSERT_OK(WriteRows(1, R"([[1,[9],"sand",42],[1,[8],"sand",0],[1,[7],"lake",42]])"));
    ASSERT_OK(WriteRows(2, R"([[2,[6],"lake",0],[2,[5],"sand",0]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9, 8, 7}, {1, 1, 1}, {1, 0, 1}));
    ASSERT_OK(CommitIndexes(2, 3, {6, 5}, {1, 1}, {0, 0}));
    auto filter = PredicateBuilder::Equal(2, "content", FieldType::STRING,
                                          Literal(FieldType::STRING, "lake", 4));
    const char* factor = Options::VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Executor> executor, CreateDefaultExecutor(1));
    VectorSearchBuilder vector(path_);
    vector.WithExecutor(executor)
        .WithPartitionFilter({{{"p", "1"}}, {{"p", "2"}}})
        .SetQuery("vec", {1}, kInnerProduct)
        .SetLimit(1)
        .WithFilter(filter);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hits, vector.ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{2, 7}}));

    ASSERT_OK_AND_ASSIGN(
        hits, vector.SetOptions({{Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, "true"}})
                  .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{2, 7}}));

    ASSERT_OK_AND_ASSIGN(hits, vector.SetOptions({{factor, "1"}}).ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{3, 6}}));
    ASSERT_OK_AND_ASSIGN(
        hits, vector.SetQuery("vec", {1}, kInnerProduct, {{factor, "3"}}).ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{2, 7}}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorScan> scan, vector.NewVectorScan());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<VectorScan::Plan> plan, scan->CreatePlan());
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<VectorRead> read,
        vector.WithFilter(PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(0)))
            .SetQuery("vec", {1}, kInnerProduct, {{factor, "2147483647"}})
            .SetLimit(2)
            .NewVectorRead());
    ASSERT_OK_AND_ASSIGN(hits, read->Read(*plan));
    ASSERT_EQ(ToRows(*hits), Rows({{2, 7}, {3, 6}}));
    ASSERT_NOK_WITH_MSG(vector.SetQuery("vec", {1}, kInnerProduct, {{factor, "0"}}).ExecuteLocal(),
                        "must be positive");
    auto id_filter = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(42));
    for (const std::shared_ptr<Predicate>& out_of_range_filter :
         {std::shared_ptr<Predicate>(), id_filter, filter}) {
        ASSERT_NOK_WITH_MSG(VectorSearchBuilder(path_)
                                .WithFilter(out_of_range_filter)
                                .SetQuery("vec", {1}, kInnerProduct, kOutOfRange)
                                .SetLimit(1)
                                .ExecuteLocal(),
                            "Vector search of 'vec' in snapshot 4 over rows [0, 2]: Vector "
                            "candidate 3 lies outside its source shard");
    }

    HybridSearchBuilder hybrid(path_);
    ASSERT_OK_AND_ASSIGN(hits, hybrid.WithExecutor(executor)
                                   .WithMemoryPool(GetDefaultPool())
                                   .WithFilter(filter)
                                   .SetOptions({{factor, "1"}})
                                   .AddVectorRoute("vec", {1}, kInnerProduct, 1, 2, {{factor, "3"}})
                                   .AddVectorRoute("vec", {1}, kInnerProduct, 1)
                                   .WithRanker(RankerType::MRR)
                                   .SetLimit(2)
                                   .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{2, 2}, {3, 1}}));

    const char* refine_from_data = Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA;
    VectorSearchBuilder partial(path_);
    partial.SetQuery("vec", {1}, kInnerProduct)
        .SetLimit(1)
        .WithFilter(filter)
        .WithFilter(id_filter);
    ASSERT_OK_AND_ASSIGN(hits, partial.ExecuteLocal());
    ASSERT_TRUE(ToRows(*hits).empty());
    ASSERT_OK_AND_ASSIGN(scan, partial.NewVectorScan());
    ASSERT_OK_AND_ASSIGN(plan, scan->CreatePlan());
    ASSERT_OK_AND_ASSIGN(read, partial.SetOptions({{refine_from_data, "true"}})
                                   .SetQuery("vec", {1}, kInnerProduct)
                                   .NewVectorRead());
    ASSERT_OK_AND_ASSIGN(hits, read->Read(*plan));
    ASSERT_EQ(ToRows(*hits), Rows({{2, 7}}));
    ASSERT_OK_AND_ASSIGN(hits,
                         partial.SetOptions({}).SetQuery("vec", {1}, kInnerProduct).ExecuteLocal());
    ASSERT_TRUE(ToRows(*hits).empty());
    ASSERT_OK_AND_ASSIGN(hits, partial.SetOptions({{refine_from_data, "true"}}).ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{2, 7}}));

    HybridSearchBuilder mixed(path_);
    ASSERT_OK_AND_ASSIGN(
        hits, mixed.WithFilter(filter)
                  .WithFilter(id_filter)
                  .SetOptions({{refine_from_data, "true"}})
                  .AddVectorRoute("vec", {1}, kInnerProduct, 1, 2, {{refine_from_data, "false"}})
                  .AddFullTextRoute("content", "lake", 1)
                  .WithRanker(RankerType::MRR)
                  .SetLimit(1)
                  .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{2, 3}}));
    HybridSearchBuilder unrefined(path_);
    ASSERT_OK_AND_ASSIGN(
        hits, unrefined.WithFilter(filter)
                  .WithFilter(id_filter)
                  .SetOptions({{refine_from_data, "false"}})
                  .AddVectorRoute("vec", {1}, kInnerProduct, 1, 2, {{refine_from_data, "true"}})
                  .AddFullTextRoute("content", "lake", 1)
                  .WithRanker(RankerType::MRR)
                  .SetLimit(1)
                  .ExecuteLocal());
    ASSERT_TRUE(ToRows(*hits).empty());

    class FailParquetOpenFileSystem : public LocalFileSystem {
     public:
        Result<std::unique_ptr<InputStream>> Open(const std::string& path) const override {
            if (StringUtils::EndsWith(path, ".parquet")) {
                return Status::IOError("simulated data read failure");
            }
            return LocalFileSystem::Open(path);
        }
    };
    Result<std::shared_ptr<ScoredGlobalIndexResult>> post_filter_error =
        VectorSearchBuilder(path_)
            .WithFileSystem(std::make_shared<FailParquetOpenFileSystem>())
            .WithFilter(filter)
            .SetQuery("vec", {1}, kInnerProduct)
            .SetLimit(1)
            .ExecuteLocal();
    ASSERT_TRUE(post_filter_error.status().IsIOError()) << post_filter_error.status().ToString();
    ASSERT_NOK_WITH_MSG(post_filter_error,
                        "Vector post-filter of 'vec' in snapshot 4 over rows [0, 2]:");
    ASSERT_NOK_WITH_MSG(post_filter_error, "simulated data read failure");
}

TEST_F(HybridSearchBuilderTest, UsesSingleFieldScalarIndexesOverlappingVectorShards) {
    ASSERT_OK(WriteRows(1, R"([[1,[9],"sand",0],[1,[8],"lake",42]])"));
    ASSERT_OK(WriteRows(2, R"([[2,[1],"sand",0]])"));
    GlobalIndexMeta vector_on_id(
        0, 1, 3, std::nullopt,
        std::make_shared<Bytes>(std::string({1, 0}), GetDefaultPool().get()));
    auto vector_file = std::make_shared<IndexFileMeta>(
        "hybrid-vector-test", "vector-on-id.index", 2, 2, std::nullopt, std::nullopt, vector_on_id);
    ASSERT_OK(CommitIndexes(1, 0, {9, 8}, {7, 6}, {}, {vector_file}));
    ASSERT_OK(CommitIndexes(2, 2, {}, {}, {0}));
    auto id_filter = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(42));
    VectorSearchBuilder vector(path_);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hits,
                         vector.SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(1)
                             .WithFilter(id_filter)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 8}}));

    HybridSearchBuilder full_text(path_);
    full_text.WithFilter(id_filter)
        .AddFullTextRoute("content", "lake", 1)
        .WithRanker(RankerType::MRR)
        .SetLimit(1);
    ASSERT_OK_AND_ASSIGN(hits, full_text.ExecuteLocal());
    ASSERT_TRUE(ToRows(*hits).empty());
    ASSERT_OK_AND_ASSIGN(
        hits, full_text.SetOptions({{Options::SCALAR_INDEX_PREFILTER_SEARCH_MODE, "full"}})
                  .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 1}}));
    ASSERT_OK_AND_ASSIGN(
        hits, full_text.SetOptions({{Options::SCALAR_INDEX_SEARCH_MODE, "full"}}).ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 1}}));
    ASSERT_OK_AND_ASSIGN(hits,
                         VectorSearchBuilder(path_)
                             .WithFilter(id_filter)
                             .SetOptions({{Options::SCALAR_INDEX_SEARCH_MODE, "full"},
                                          {Options::SCALAR_INDEX_PREFILTER_SEARCH_MODE, "fast"}})
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(1)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 8}}));
    ASSERT_OK_AND_ASSIGN(
        hits, full_text
                  .AddVectorRoute("vec", {1}, kInnerProduct, 1, 2,
                                  {{Options::SCALAR_INDEX_PREFILTER_SEARCH_MODE, "fast"}})
                  .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 3}}));

    GlobalIndexMeta compound(0, 1, 3, std::vector<int32_t>{2},
                             std::make_shared<Bytes>(std::string({1, 0}), GetDefaultPool().get()));
    auto file = std::make_shared<IndexFileMeta>("hybrid-filter-test", "compound.index", 2, 2,
                                                std::nullopt, std::nullopt, compound);
    ASSERT_OK(CommitIndexes(1, 0, {}, {}, {0}, {file}));
    ASSERT_OK_AND_ASSIGN(hits, vector.ExecuteLocal());
    ASSERT_TRUE(ToRows(*hits).empty());

    ASSERT_OK(CommitIndexes(1, 1, {}, {}, {1}));
    ASSERT_OK_AND_ASSIGN(hits,
                         vector
                             .SetQuery("vec", {1}, kInnerProduct,
                                       {{Options::VECTOR_INDEX_POST_FILTER_CANDIDATES_FACTOR, "1"}})
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 8}}));
}

TEST_F(HybridSearchBuilderTest, TimeTravelUsesHistoricalFieldIds) {
    ASSERT_OK(WriteRows(1, R"([[1,[9],"lake",42]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9}, {7}, {1}));
    auto fs = dir_->GetFileSystem();
    SnapshotManager snapshots(fs, path_);
    TagManager tags(fs, path_);
    ASSERT_OK_AND_ASSIGN(Snapshot indexed, snapshots.LoadSnapshot(2));
    ASSERT_OK_AND_ASSIGN(std::string tag_json, indexed.ToJsonString());
    ASSERT_OK(WriteRows(2, R"([[2,[4],"sand",0]])"));
    SchemaManager schemas(fs, path_);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> original,
                         schemas.ReadSchema(indexed.SchemaId()));
    auto vector_type = arrow::list(arrow::float32());
    auto replaced = arrow::schema(
        {arrow::field("p", arrow::int32()), arrow::field("old_vec", vector_type),
         arrow::field("old_content", arrow::utf8()), arrow::field("id", arrow::int32()),
         arrow::field("vec", vector_type), arrow::field("content", arrow::binary())});
    auto current_options = original->Options();
    current_options[Options::BLOB_FIELD] = "content";
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TableSchema> next,
        TableSchema::Create(1, replaced, original->PartitionKeys(), {}, current_options));
    ASSERT_OK_AND_ASSIGN(std::string json, next->ToJsonString());
    const std::string latest_schema_path =
        PathUtil::JoinPath(schemas.SchemaDirectory(), "schema-1");
    ASSERT_OK(fs->AtomicStore(latest_schema_path, json));

    const std::map<std::string, std::string> tag = {{Options::SCAN_TAG_NAME, "indexed"}};
    VectorSearchBuilder vector(path_);
    vector.SetOptions(tag).SetQuery("vec", {1}, kInnerProduct).SetLimit(1);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorScan> vector_scan, vector.NewVectorScan());
    ASSERT_NOK(vector_scan->CreatePlan());
    ASSERT_OK(fs->WriteFile(tags.TagPath("indexed"), tag_json, false));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<VectorScan::Plan> vector_plan, vector_scan->CreatePlan());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorRead> vector_read, vector.NewVectorRead());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hits,
                         vector_read->Read(*vector_plan));
    ASSERT_EQ(ToRows(*hits), Rows({{0, 9}}));
    VectorSearchBuilder current(path_);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorRead> current_read,
                         current.SetQuery("vec", {1}, kInnerProduct).SetLimit(1).NewVectorRead());
    ASSERT_NOK_WITH_MSG(current_read->Read(*vector_plan), "different table, branch or field");
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<VectorRead> renamed_read,
        current.SetQuery("old_vec", {1}, kInnerProduct).SetLimit(1).NewVectorRead());
    ASSERT_NOK_WITH_MSG(renamed_read->Read(*vector_plan), "different table, branch or field");
    class ForeignPlan : public VectorScan::Plan {
     public:
        std::optional<int64_t> SnapshotId() const override {
            return std::nullopt;
        }
    };
    ForeignPlan foreign_plan;
    ASSERT_NOK_WITH_MSG(vector_read->Read(foreign_plan), "different table, branch or field");
    for (const auto& [root, branch] : std::vector<std::pair<std::string, std::string>>{
             {PathUtil::JoinPath(dir_->Str(), "other"), "main"}, {path_, "dev"}}) {
        SchemaManager other_schemas(fs, root, branch);
        ASSERT_OK(other_schemas.CreateTable(arrow::schema(row_type_->fields()),
                                            original->PartitionKeys(), {}, original->Options()));
        VectorSearchBuilder other(root);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorRead> other_read,
                             other.SetOptions({{Options::BRANCH, branch}})
                                 .SetQuery("vec", {1}, kInnerProduct)
                                 .SetLimit(1)
                                 .NewVectorRead());
        ASSERT_NOK_WITH_MSG(other_read->Read(*vector_plan), "different table, branch or field");
    }
    ASSERT_OK(WriteRows(1, R"([[1,[5],"lake",7]])", "dev"));
    ASSERT_OK(CommitIndexes(1, 0, {5}, {6}, {1}, {}, "dev"));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Catalog> catalog, Catalog::Create(dir_->Str(), {}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> dev_table,
                         catalog->GetTable(Identifier("db", "hybrid$branch_dev")));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorSearchBuilder> dev_vector,
                         dev_table->NewVectorSearchBuilder());
    ASSERT_OK_AND_ASSIGN(
        hits, dev_vector->SetQuery("vec", {1}, kInnerProduct).SetLimit(1).ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{0, 5}}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HybridSearchBuilder> dev_hybrid,
                         dev_table->NewHybridSearchBuilder());
    ASSERT_OK_AND_ASSIGN(hits, dev_hybrid->AddVectorRoute("vec", {1}, kInnerProduct, 1)
                                   .AddFullTextRoute("content", "lake", 1)
                                   .WithRanker(RankerType::MRR)
                                   .SetLimit(1)
                                   .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{0, 2}}));
    HybridSearchBuilder dev_by_path(path_);
    ASSERT_OK_AND_ASSIGN(hits, dev_by_path.SetOptions({{Options::BRANCH, "dev"}})
                                   .AddVectorRoute("vec", {1}, kInnerProduct, 1)
                                   .AddFullTextRoute("content", "lake", 1)
                                   .WithRanker(RankerType::MRR)
                                   .SetLimit(1)
                                   .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{0, 2}}));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> latest,
                         catalog->GetTable(Identifier("db", "hybrid")));
    ASSERT_EQ(latest->GetSchema()->FieldNames(), next->FieldNames());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HybridSearchBuilder> bound,
                         latest->NewHybridSearchBuilder());
    HybridSearchBuilder by_path(path_);
    for (auto* builder : {bound.get(), &by_path}) {
        builder->AddVectorRoute("vec", {1}, kInnerProduct, 1)
            .AddFullTextRoute("content", "lake", 1)
            .WithRanker(RankerType::MRR)
            .SetLimit(1);
        ASSERT_OK_AND_ASSIGN(hits, builder->ExecuteLocal());
        ASSERT_TRUE(ToRows(*hits).empty());
        for (const auto& option : std::map<std::string, std::string>{
                 {Options::SCAN_SNAPSHOT_ID, std::to_string(indexed.Id())},
                 {Options::SCAN_TAG_NAME, "indexed"},
                 {Options::SCAN_TIMESTAMP_MILLIS, std::to_string(indexed.TimeMillis())}}) {
            ASSERT_OK_AND_ASSIGN(hits, builder->SetOptions({option}).ExecuteLocal());
            ASSERT_EQ(ToRows(*hits), Rows({{0, 2}}));
        }
    }
    vector.WithFilter(PredicateBuilder::Equal(2, "content", FieldType::STRING,
                                              Literal(FieldType::STRING, "lake", 4)));
    ASSERT_OK_AND_ASSIGN(vector_scan, vector.NewVectorScan());
    ASSERT_OK_AND_ASSIGN(vector_plan, vector_scan->CreatePlan());
    ASSERT_OK_AND_ASSIGN(vector_read, vector.NewVectorRead());
    ASSERT_OK_AND_ASSIGN(hits, vector_read->Read(*vector_plan));
    ASSERT_EQ(ToRows(*hits), Rows({{0, 9}}));

    ASSERT_OK_AND_ASSIGN(Snapshot newer, snapshots.LoadSnapshot(indexed.Id() + 1));
    ASSERT_OK_AND_ASSIGN(tag_json, newer.ToJsonString());
    ASSERT_OK(fs->WriteFile(tags.TagPath("indexed"), tag_json, true));
    ASSERT_OK(fs->Delete(snapshots.SnapshotPath(indexed.Id())));
    const std::string retained_schemas = PathUtil::JoinPath(path_, "retained-schemas");
    ASSERT_OK(fs->Rename(schemas.SchemaDirectory(), retained_schemas));
    ASSERT_OK_AND_ASSIGN(hits, vector_read->Read(*vector_plan));
    ASSERT_EQ(ToRows(*hits), Rows({{0, 9}}));
    ASSERT_OK(fs->Rename(retained_schemas, schemas.SchemaDirectory()));

    ASSERT_OK_AND_ASSIGN(vector_plan, vector_scan->CreatePlan());
    ASSERT_EQ(vector_plan->SnapshotId(), newer.Id());

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorScan> latest_scan,
                         current.SetQuery("vec", {1}, kInnerProduct).SetLimit(1).NewVectorScan());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<VectorScan::Plan> pinned_plan, latest_scan->CreatePlan());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorRead> pinned_read, current.NewVectorRead());

    current_options[Options::QUERY_AUTH_ENABLED] = "true";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> protected_schema,
                         next->Copy(current_options));
    ASSERT_OK_AND_ASSIGN(std::string protected_json, protected_schema->ToJsonString());
    ASSERT_OK(fs->WriteFile(latest_schema_path, protected_json, true));
    ASSERT_NOK_WITH_MSG(bound->SetOptions(tag).ExecuteLocal(), "row filters and column masks");
    ASSERT_NOK_WITH_MSG(latest_scan->CreatePlan(), "row filters and column masks");
    ASSERT_OK_AND_ASSIGN(hits, pinned_read->Read(*pinned_plan));
    ASSERT_TRUE(ToRows(*hits).empty());
}

TEST_F(HybridSearchBuilderTest, PinsSnapshotAcrossRoutesAndSplitScanRead) {
    VectorSearchBuilder future(path_);
    future.SetOptions({{Options::SCAN_SNAPSHOT_ID, "2"}}).SetQuery("vec", {1}, kInnerProduct);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorScan> future_scan, future.NewVectorScan());
    ASSERT_NOK(future_scan->CreatePlan());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorSearchBuilder> vector,
                         table_->NewVectorSearchBuilder());
    vector->SetQuery("vec", {1}, kInnerProduct).SetLimit(1);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorScan> scan, vector->NewVectorScan());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<VectorScan::Plan> empty_plan, scan->CreatePlan());
    ASSERT_EQ(empty_plan->SnapshotId(), std::nullopt);

    ASSERT_OK(WriteRows(
        1, R"([[1,[2],"lake",42],[1,[8],"sand",42],[1,[9],"sand",42],[1,[10],"lake",42]])"));
    ASSERT_OK(CommitIndexes(1, 0, {2, 8}, {1, 2}, {1, 1}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<VectorScan::Plan> previously_missing,
                         future_scan->CreatePlan());
    ASSERT_EQ(previously_missing->SnapshotId(), 2);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<VectorScan::Plan> plan, scan->CreatePlan());
    ASSERT_EQ(plan->SnapshotId(), 2);

    SnapshotManager snapshots(dir_->GetFileSystem(), path_);
    ASSERT_OK_AND_ASSIGN(Snapshot first, snapshots.LoadSnapshot(*plan->SnapshotId()));
    ASSERT_TRUE(first.IndexManifest());
    const std::string snapshot_path = snapshots.SnapshotPath(first.Id());
    auto fs = std::make_shared<CommitOnManifestOpen>(*first.IndexManifest(), [this, snapshot_path] {
        PAIMON_RETURN_NOT_OK(CommitIndexes(1, 2, {9, 10}, {12, 40}, {1, 1}));
        return dir_->GetFileSystem()->Delete(snapshot_path);
    });
    HybridSearchBuilder search(path_);
    search.WithFileSystem(fs)
        .SetOptions({{Options::DELETION_VECTORS_ENABLED, "true"},
                     {Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, "true"}})
        .WithFilter(PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(42)))
        .WithFilter(PredicateBuilder::Equal(2, "content", FieldType::STRING,
                                            Literal(FieldType::STRING, "lake", 4)))
        .AddVectorRoute("vec", {1}, kInnerProduct, 1, 1, {{Options::SCAN_SNAPSHOT_ID, "1"}})
        .AddFullTextRoute("content", "lake", 1)
        .SetLimit(1);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hits, search.ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{0, 2.0f / 61}}));
    ASSERT_OK_AND_ASSIGN(std::string snapshot_json, first.ToJsonString());
    ASSERT_OK(dir_->GetFileSystem()->WriteFile(snapshot_path, snapshot_json, false));
    ASSERT_OK(snapshots.LoadSnapshot(first.Id() + 1));
    ASSERT_OK_AND_ASSIGN(hits, search.WithRanker(RankerType::RRF).ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{3, 2.0f / 61}}));
    ASSERT_OK_AND_ASSIGN(hits,
                         search
                             .SetOptions({{Options::SCAN_SNAPSHOT_ID, std::to_string(first.Id())},
                                          {Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, "true"}})
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{0, 2.0f / 61}}));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorRead> read, vector->NewVectorRead());
    ASSERT_OK_AND_ASSIGN(hits, read->Read(*empty_plan));
    ASSERT_TRUE(ToRows(*hits).empty());
    ASSERT_OK_AND_ASSIGN(hits, read->Read(*plan));
    ASSERT_EQ(ToRows(*hits), Rows({{1, 8}}));
    ASSERT_OK_AND_ASSIGN(hits, vector->ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{3, 10}}));
    const std::map<std::string, std::string> pinned = {
        {Options::SCAN_SNAPSHOT_ID, std::to_string(first.Id())}};
    ASSERT_OK(dir_->GetFileSystem()->Delete(snapshots.SnapshotPath(first.Id())));
    ASSERT_OK_AND_ASSIGN(
        read, vector->SetOptions(pinned).SetQuery("vec", {-1}, kInnerProduct).NewVectorRead());
    ASSERT_OK_AND_ASSIGN(hits, read->Read(*plan));
    ASSERT_EQ(ToRows(*hits), Rows({{0, -2}}));
}

TEST_F(HybridSearchBuilderTest, EmptyTableAndValidation) {
    HybridSearchBuilder empty(path_);
    ASSERT_NOK(empty.SetLimit(1).ExecuteLocal());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hits,
                         empty.WithFilter(nullptr)
                             .AddVectorRoute("vec", {1}, kInnerProduct, 2)
                             .AddFullTextRoute("content", "lake", 2)
                             .ExecuteLocal());
    ASSERT_TRUE(ToRows(*hits).empty());
    ASSERT_OK_AND_ASSIGN(hits, VectorSearchBuilder(path_)
                                   .WithFilter(nullptr)
                                   .SetQuery("vec", {1}, kInnerProduct)
                                   .SetLimit(1)
                                   .ExecuteLocal());
    ASSERT_TRUE(ToRows(*hits).empty());
    ASSERT_NOK_WITH_MSG(VectorSearchBuilder(path_)
                            .SetOptions({{Options::SCAN_TIMESTAMP_MILLIS, "0"}})
                            .SetQuery("vec", {1}, kInnerProduct)
                            .SetLimit(1)
                            .ExecuteLocal(),
                        "There is currently no snapshot earlier than or equal to timestamp");
    ASSERT_NOK(empty.SetLimit(0).ExecuteLocal());
    // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
    ASSERT_NOK_WITH_MSG(empty.SetLimit(1).WithRanker(static_cast<RankerType>(99)).ExecuteLocal(),
                        "Unsupported hybrid ranker");
    for (float weight : {0.0f, -1.0f, std::numeric_limits<float>::quiet_NaN(),
                         std::numeric_limits<float>::infinity()}) {
        HybridSearchBuilder builder(path_);
        ASSERT_NOK_WITH_MSG(
            builder.SetLimit(1)
                .AddFullTextRoute("content", "lake", 1)
                .AddFullTextRoute("content", "lake", 1, weight)
                .ExecuteLocal(),
            "Hybrid full-text route 2 on 'content': Search route weight must be finite and "
            "positive");
    }
    ASSERT_NOK(HybridSearchBuilder(path_)
                   .SetLimit(1)
                   .AddVectorRoute("", {1}, kInnerProduct, 1)
                   .ExecuteLocal());
    ASSERT_NOK(HybridSearchBuilder(path_)
                   .SetLimit(1)
                   .AddVectorRoute("vec", {}, kInnerProduct, 1)
                   .ExecuteLocal());
    ASSERT_NOK(HybridSearchBuilder(path_)
                   .SetLimit(1)
                   .AddVectorRoute("vec", {1}, kInnerProduct, 0)
                   .ExecuteLocal());
    ASSERT_NOK_WITH_MSG(HybridSearchBuilder(path_)
                            .SetLimit(1)
                            .AddVectorRoute("missing", {1}, kInnerProduct, 1)
                            .ExecuteLocal(),
                        "does not exist");
    ASSERT_NOK_WITH_MSG(HybridSearchBuilder(path_)
                            .SetLimit(1)
                            .AddFullTextRoute("missing", "lake", 1)
                            .ExecuteLocal(),
                        "Text column 'missing' does not exist.");
    ASSERT_NOK_WITH_MSG(HybridSearchBuilder("")
                            .SetLimit(1)
                            .AddVectorRoute("vec", {1}, kInnerProduct, 1)
                            .ExecuteLocal(),
                        "empty");
    ASSERT_NOK_WITH_MSG(HybridSearchBuilder(PathUtil::JoinPath(dir_->Str(), "missing_table"))
                            .SetLimit(1)
                            .AddVectorRoute("vec", {1}, kInnerProduct, 1)
                            .ExecuteLocal(),
                        "schema file not found");
    ASSERT_NOK_WITH_MSG(HybridSearchBuilder(path_)
                            .WithMemoryPool(nullptr)
                            .SetLimit(1)
                            .AddVectorRoute("vec", {1}, kInnerProduct, 1)
                            .ExecuteLocal(),
                        "memory pool is null pointer");
    ASSERT_NOK_WITH_MSG(VectorSearchBuilder(path_)
                            .WithMemoryPool(nullptr)
                            .SetQuery("vec", {1}, kInnerProduct)
                            .SetLimit(1)
                            .ExecuteLocal(),
                        "memory pool is null pointer");
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> ft_match,
        PredicateBuilder::FullTextMatch(2, FieldType::STRING,
                                        std::make_shared<FullTextMatch>("content", "lake")));
    ASSERT_NOK_WITH_MSG(HybridSearchBuilder(path_)
                            .WithFilter(ft_match)
                            .SetLimit(1)
                            .AddVectorRoute("vec", {1}, kInnerProduct, 1)
                            .ExecuteLocal(),
                        "FullTextMatch predicate execution is not implemented yet");
    ASSERT_NOK_WITH_MSG(empty.WithRanker(RankerType::RRF)
                            .SetOptions({{Options::QUERY_AUTH_ENABLED, "true"}})
                            .ExecuteLocal(),
                        "row filters and column masks");
    HybridSearchBuilder route_mode(path_);
    ASSERT_NOK_WITH_MSG(route_mode.SetLimit(1)
                            .AddVectorRoute("vec", {1}, kInnerProduct, 1, 1,
                                            {{Options::VECTOR_INDEX_SEARCH_MODE, "full"}})
                            .ExecuteLocal(),
                        "full and detail are not supported");
    ASSERT_OK(VectorSearchBuilder(path_)
                  .SetOptions({{Options::SCALAR_INDEX_PREFILTER_SEARCH_MODE, "full"}})
                  .SetQuery("vec", {1}, kInnerProduct)
                  .SetLimit(1)
                  .ExecuteLocal());
    ASSERT_NOK_WITH_MSG(
        VectorSearchBuilder(path_)
            .WithFilter(PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(1)))
            .SetOptions({{Options::SCALAR_INDEX_PREFILTER_SEARCH_MODE, "full"}})
            .SetQuery("vec", {1}, kInnerProduct)
            .SetLimit(1)
            .ExecuteLocal(),
        "a vector search with a row filter only supports the fast");
    ASSERT_NOK_WITH_MSG(
        VectorSearchBuilder(path_)
            .WithFilter(PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(1)))
            .SetOptions({{Options::SCALAR_INDEX_SEARCH_MODE, "full"}})
            .SetQuery("vec", {1}, kInnerProduct)
            .SetLimit(1)
            .ExecuteLocal(),
        "a vector search with a row filter only supports the fast");
    ASSERT_NOK_WITH_MSG(
        VectorSearchBuilder(path_).SetQuery("", {1}, kInnerProduct).SetLimit(1).ExecuteLocal(),
        "Vector search requires a column");
    ASSERT_NOK_WITH_MSG(VectorSearchBuilder(path_).NewVectorScan(),
                        "Vector column '' does not exist.");
    ASSERT_NOK_WITH_MSG(
        VectorSearchBuilder(path_).SetQuery("missing", {}, kInnerProduct).NewVectorScan(),
        "Vector column 'missing' does not exist.");
    ASSERT_NOK_WITH_MSG(
        VectorSearchBuilder(path_).SetQuery("id", {1}, kInnerProduct).SetLimit(1).ExecuteLocal(),
        "Unsupported vector column type");
    ASSERT_NOK_WITH_MSG(HybridSearchBuilder(path_)
                            .SetLimit(1)
                            .AddVectorRoute("content", {1}, kInnerProduct, 1)
                            .ExecuteLocal(),
                        "Unsupported vector column type");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Catalog> catalog, Catalog::Create(dir_->Str(), {}));
    auto vector_types_schema =
        arrow::schema({arrow::field("fixed_vec", arrow::fixed_size_list(arrow::float32(), 2)),
                       arrow::field("int_list", arrow::list(arrow::int32()))});
    ArrowSchema vector_types_c_schema;
    ASSERT_TRUE(arrow::ExportSchema(*vector_types_schema, &vector_types_c_schema).ok());
    const Identifier vector_types_name("db", "vector_types");
    ASSERT_OK(catalog->CreateTable(vector_types_name, &vector_types_c_schema, {}, {},
                                   {{Options::FILE_FORMAT, "parquet"},
                                    {Options::DATA_EVOLUTION_ENABLED, "true"},
                                    {Options::ROW_TRACKING_ENABLED, "true"}},
                                   false));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> vector_types_table,
                         catalog->GetTable(vector_types_name));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorSearchBuilder> fixed_vec_search,
                         vector_types_table->NewVectorSearchBuilder());
    ASSERT_OK(
        fixed_vec_search->SetQuery("fixed_vec", {1, 2}, kInnerProduct).SetLimit(1).NewVectorScan());
    GlobalIndexMeta fixed_vec_meta(
        0, 1, 0, std::nullopt,
        std::make_shared<Bytes>(std::string({3, 7}), GetDefaultPool().get()));
    auto fixed_vec_file = std::make_shared<IndexFileMeta>(
        "hybrid-vector-test", "fixed-vec.index", 2, 2, std::nullopt, std::nullopt, fixed_vec_meta);
    auto fixed_vec_msg = std::make_shared<CommitMessageImpl>(BinaryRow::EmptyRow(), 0, std::nullopt,
                                                             DataIncrement({fixed_vec_file}),
                                                             CompactIncrement({}, {}, {}));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<CommitContext> fixed_vec_ctx,
        CommitContextBuilder(vector_types_table->GetRootPath(), "fixed-vec-test").Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> fixed_vec_commit,
                         FileStoreCommit::Create(std::move(fixed_vec_ctx)));
    ASSERT_OK(fixed_vec_commit->Commit({fixed_vec_msg}));
    ASSERT_OK_AND_ASSIGN(
        hits,
        fixed_vec_search->SetQuery("fixed_vec", {1, 2}, kInnerProduct).SetLimit(1).ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 7}}));
    ASSERT_NOK_WITH_MSG(
        fixed_vec_search->SetQuery("fixed_vec", {1}, kInnerProduct).SetLimit(1).ExecuteLocal(),
        "Vector query dimension 1 does not match column 'fixed_vec' dimension 2");
    ASSERT_NOK_WITH_MSG(fixed_vec_search->SetQuery("fixed_vec", {1, 2, 3}, kInnerProduct)
                            .SetLimit(1)
                            .NewVectorRead(),
                        "Vector query dimension 3 does not match column 'fixed_vec' dimension 2");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HybridSearchBuilder> fixed_vec_hybrid,
                         vector_types_table->NewHybridSearchBuilder());
    ASSERT_NOK_WITH_MSG(fixed_vec_hybrid->AddVectorRoute("fixed_vec", {1}, kInnerProduct, 1)
                            .SetLimit(1)
                            .ExecuteLocal(),
                        "Vector query dimension 1 does not match column 'fixed_vec' dimension 2");
    ASSERT_NOK_WITH_MSG(
        fixed_vec_search->SetQuery("int_list", {1}, kInnerProduct).SetLimit(1).NewVectorScan(),
        "Unsupported vector column type");
    ASSERT_OK(VectorSearchBuilder(path_).SetQuery("vec", {}, kInnerProduct).NewVectorScan());
    ASSERT_NOK_WITH_MSG(
        VectorSearchBuilder(path_).SetQuery("vec", {}, kInnerProduct).SetLimit(1).ExecuteLocal(),
        "Vector search requires a column");
    ASSERT_NOK_WITH_MSG(
        VectorSearchBuilder(path_).SetQuery("vec", {1}, kInnerProduct).SetLimit(0).ExecuteLocal(),
        "Vector search requires a column");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorSearchBuilder> vector,
                         table_->NewVectorSearchBuilder());
    vector->SetQuery("vec", {1}, kInnerProduct).SetLimit(1);
    ASSERT_NOK_WITH_MSG(vector->SetOptions({{Options::TYPE, "format-table"}}).ExecuteLocal(),
                        "type contradicts the loaded table");
    ASSERT_NOK_WITH_MSG(vector->SetOptions({{Options::BRANCH, "dev"}}).ExecuteLocal(),
                        "branch contradicts the loaded table");
    ASSERT_NOK_WITH_MSG(
        vector->SetOptions({}).WithFileSystem(std::make_shared<LocalFileSystem>()).ExecuteLocal(),
        "file system contradicts the loaded table");
    ASSERT_OK_AND_ASSIGN(vector, table_->NewVectorSearchBuilder());
    vector->SetQuery("vec", {1}, kInnerProduct).SetLimit(1);
    ASSERT_OK(
        vector->SetOptions({{Options::VECTOR_INDEX_SEARCH_MODE, "detail"}})
            .SetQuery("vec", {1}, kInnerProduct, {{Options::VECTOR_INDEX_SEARCH_MODE, "fast"}})
            .ExecuteLocal());
    ASSERT_NOK_WITH_MSG(
        vector->SetOptions({{Options::SCAN_MODE, "latest-full"}, {Options::SCAN_SNAPSHOT_ID, "1"}})
            .NewVectorRead(),
        "scan.snapshot-id must be null when you use latest-full for scan.mode");
    ASSERT_NOK_WITH_MSG(vector->NewVectorScan(),
                        "scan.snapshot-id must be null when you use latest-full for scan.mode");
    for (const char* unsupported_selector : {"scan.version", "scan.watermark"}) {
        const std::map<std::string, std::string> selector_opts = {{unsupported_selector, "1"}};
        VectorSearchBuilder unsupported_vec(path_);
        unsupported_vec.SetOptions(selector_opts).SetQuery("vec", {1}, kInnerProduct).SetLimit(1);
        ASSERT_TRUE(unsupported_vec.ExecuteLocal().status().IsNotImplemented());
        ASSERT_TRUE(unsupported_vec.NewVectorScan().status().IsNotImplemented());
        ASSERT_TRUE(unsupported_vec.NewVectorRead().status().IsNotImplemented());
        FullTextSearchBuilder unsupported_ft(path_);
        unsupported_ft.SetOptions(selector_opts).SetQuery("content", "lake").SetLimit(1);
        ASSERT_TRUE(unsupported_ft.ExecuteLocal().status().IsNotImplemented());
        ASSERT_TRUE(unsupported_ft.NewFullTextScan().status().IsNotImplemented());
        ASSERT_TRUE(unsupported_ft.NewFullTextRead().status().IsNotImplemented());
        ASSERT_TRUE(HybridSearchBuilder(path_)
                        .SetOptions(selector_opts)
                        .AddVectorRoute("vec", {1}, kInnerProduct, 1)
                        .AddFullTextRoute("content", "lake", 1)
                        .SetLimit(1)
                        .ExecuteLocal()
                        .status()
                        .IsNotImplemented());
    }
}

TEST_F(HybridSearchBuilderTest, SkipsDeletedRowsAndDeadVectorShards) {
    ASSERT_OK_AND_ASSIGN(auto first_msgs, WriteRows(1, R"([[1,[9],"lake",10],[1,[2],"lake",42]])"));
    ASSERT_OK_AND_ASSIGN(auto second_msgs,
                         WriteRows(1, R"([[1,[8],"lake",42],[1,[7],"lake",42]])"));
    ASSERT_OK_AND_ASSIGN(auto third_msgs, WriteRows(1, R"([[1,[6],"lake",42],[1,[5],"lake",42]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9, 2}, {9, 3}, {1, 0}));
    ASSERT_OK(CommitIndexes(1, 2, {8, 7}, {4, 5}, {0, 0}));
    GlobalIndexMeta dead_shard_meta(
        4, 5, 1, std::nullopt, std::make_shared<Bytes>(std::string({1}), GetDefaultPool().get()));
    auto dead_shard =
        std::make_shared<IndexFileMeta>("hybrid-vector-test", "dead-shard.index", 2, 2,
                                        std::nullopt, std::nullopt, dead_shard_meta);
    ASSERT_OK(CommitIndexes(1, 4, {}, {10, 11}, {}, {dead_shard}));

    ASSERT_OK(CommitDeletionVector(first_msgs[0], {0}));
    ASSERT_OK(CommitDeletionVector(third_msgs[0], {0, 1}));

    const std::map<std::string, std::string> dv_options = {
        {Options::DELETION_VECTORS_ENABLED, "true"}};
    VectorSearchBuilder vector(path_);
    vector.SetOptions(dv_options).SetQuery("vec", {1}, kInnerProduct).SetLimit(3);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hits, vector.ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2}, {2, 8}, {3, 7}}));

    auto deleted_only_filter = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(10));
    ASSERT_OK_AND_ASSIGN(hits, vector.WithFilter(deleted_only_filter).ExecuteLocal());
    ASSERT_TRUE(ToRows(*hits).empty());

    HybridSearchBuilder hybrid(path_);
    ASSERT_OK_AND_ASSIGN(hits, hybrid.SetOptions(dv_options)
                                   .AddVectorRoute("vec", {1}, kInnerProduct, 2)
                                   .AddFullTextRoute("content", "lake", 2)
                                   .WithRanker(RankerType::MRR)
                                   .SetLimit(2)
                                   .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{2, 1.5f}, {3, 1.5f}}));

    VectorSearchBuilder converted(path_);
    ASSERT_OK_AND_ASSIGN(hits, converted.SetOptions(dv_options)
                                   .SetQuery("vec", {1}, kEuclidean)
                                   .SetLimit(2)
                                   .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 1.0f / 3.0f}, {3, 1.0f / 8.0f}}));
    ASSERT_OK_AND_ASSIGN(hits, converted.SetQuery("vec", {1}, kCosine).SetLimit(2).ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, -1.0f}, {3, -6.0f}}));
    ASSERT_OK_AND_ASSIGN(hits, HybridSearchBuilder(path_)
                                   .SetOptions(dv_options)
                                   .AddVectorRoute("vec", {1}, kEuclidean, 2, 2.0f)
                                   .WithRanker(RankerType::WEIGHTED_SCORE)
                                   .SetLimit(2)
                                   .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2.0f}, {3, 0.0f}}));
    ASSERT_FLOAT_EQ(TableSearchContext::ToSimilarityScore(kEuclidean, 1.0f), 0.5f);
    ASSERT_FLOAT_EQ(TableSearchContext::ToSimilarityScore(kEuclidean, 8.0f), 1.0f / 9.0f);
    ASSERT_FLOAT_EQ(TableSearchContext::ToSimilarityScore(kCosine, 0.25f), 0.75f);
    ASSERT_FLOAT_EQ(TableSearchContext::ToSimilarityScore(kInnerProduct, 3.5f), 3.5f);
    ASSERT_NOK_WITH_MSG(VectorSearchBuilder(path_)
                            .SetQuery("vec", {1}, VectorSearch::DistanceType::UNKNOWN)
                            .SetLimit(1)
                            .ExecuteLocal(),
                        "VectorSearch requires DistanceType EUCLIDEAN, INNER_PRODUCT or COSINE");
    ASSERT_NOK_WITH_MSG(HybridSearchBuilder(path_)
                            .AddVectorRoute("vec", {1}, VectorSearch::DistanceType::UNKNOWN, 1)
                            .SetLimit(1)
                            .ExecuteLocal(),
                        "VectorSearch requires DistanceType EUCLIDEAN, INNER_PRODUCT or COSINE");

    ASSERT_OK_AND_ASSIGN(RowRangeIndex live_shards, RowRangeIndex::Create({Range(0, 3)}));
    for (bool enable_dv : {false, true}) {
        std::map<std::string, std::string> scan_options = {
            {Options::DELETION_VECTORS_ENABLED, enable_dv ? "true" : "false"}};
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<GlobalIndexScan> global_scan,
            GlobalIndexScan::Create(path_, std::nullopt, std::shared_ptr<Predicate>(), scan_options,
                                    dir_->GetFileSystem(), nullptr, GetDefaultPool()));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexReader> union_reader,
                             global_scan->CreateReader("vec", "hybrid-vector-test", live_shards));
        ASSERT_TRUE(union_reader);
        auto query =
            std::make_shared<VectorSearch>("vec", 2, std::vector<float>{1}, nullptr, nullptr,
                                           std::nullopt, std::map<std::string, std::string>());
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> raw_hits,
                             union_reader->VisitVectorSearch(query));
        if (enable_dv) {
            ASSERT_EQ(ToRows(*raw_hits), Rows({{1, 2.0f}, {2, 8.0f}, {3, 7.0f}}));
        } else {
            ASSERT_EQ(ToRows(*raw_hits), Rows({{0, 9.0f}, {1, 2.0f}, {2, 8.0f}, {3, 7.0f}}));
        }
    }

    ScanContextBuilder dv_scan_builder(path_);
    dv_scan_builder.WithFileSystem(dir_->GetFileSystem()).SetOptions(dv_options);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> dv_scan_ctx, dv_scan_builder.Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> dv_table_scan,
                         TableScan::Create(std::move(dv_scan_ctx)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> dv_plan, dv_table_scan->CreatePlan());
    ASSERT_EQ(dv_plan->Splits().size(), 1u);
    auto dv_split = std::dynamic_pointer_cast<DataSplitImpl>(dv_plan->Splits()[0]);
    ASSERT_TRUE(dv_split);
    std::string dead_shard_dv;
    for (size_t i = 0; i < dv_split->DataFiles().size(); ++i) {
        if (dv_split->DataFiles()[i]->first_row_id == 4 && dv_split->DeletionFiles()[i]) {
            dead_shard_dv = dv_split->DeletionFiles()[i]->path;
        }
    }
    ASSERT_FALSE(dead_shard_dv.empty());
    ASSERT_OK(dir_->GetFileSystem()->Delete(dead_shard_dv));
    ASSERT_NOK_WITH_MSG(VectorSearchBuilder(path_)
                            .SetOptions(dv_options)
                            .SetQuery("vec", {1}, kInnerProduct)
                            .SetLimit(3)
                            .ExecuteLocal(),
                        PathUtil::GetName(dead_shard_dv));
    ASSERT_OK_AND_ASSIGN(hits, VectorSearchBuilder(path_)
                                   .SetOptions(dv_options)
                                   .WithFilter(deleted_only_filter)
                                   .SetQuery("vec", {1}, kInnerProduct)
                                   .SetLimit(3)
                                   .ExecuteLocal());
    ASSERT_TRUE(ToRows(*hits).empty());
}

TEST_F(HybridSearchBuilderTest, UsesSelectedSnapshotDeletionVectorSettings) {
    ASSERT_OK_AND_ASSIGN(auto msgs, WriteRows(1, R"([[1,[9],"lake",1],[1,[2],"lake",2]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9, 2}, {9, 2}, {}));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorSearchBuilder> bound_vector,
                         table_->NewVectorSearchBuilder());
    bound_vector->SetQuery("vec", {1}, kInnerProduct).SetLimit(1);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorScan> reused_scan, bound_vector->NewVectorScan());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<VectorScan::Plan> plan_before, reused_scan->CreatePlan());
    ASSERT_EQ(plan_before->SnapshotId(), 2);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorRead> reused_read, bound_vector->NewVectorRead());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hits,
                         reused_read->Read(*plan_before));
    ASSERT_EQ(ToRows(*hits), Rows({{0, 9}}));

    auto fs = dir_->GetFileSystem();
    SchemaManager schemas(fs, path_);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> schema0, schemas.ReadSchema(0));
    auto dv_schema_options = schema0->Options();
    dv_schema_options[Options::DELETION_VECTORS_ENABLED] = "true";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema1,
                         TableSchema::Create(1, schema0->LogicalArrowSchema(),
                                             schema0->PartitionKeys(), {}, dv_schema_options));
    ASSERT_OK_AND_ASSIGN(std::string schema1_json, schema1->ToJsonString());
    ASSERT_OK(
        fs->AtomicStore(PathUtil::JoinPath(schemas.SchemaDirectory(), "schema-1"), schema1_json));
    ASSERT_OK(CommitDeletionVector(msgs[0], {0}));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<VectorScan::Plan> plan_after, reused_scan->CreatePlan());
    ASSERT_EQ(plan_after->SnapshotId(), 3);
    ASSERT_OK_AND_ASSIGN(hits, reused_read->Read(*plan_after));
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2}}));
    ASSERT_OK_AND_ASSIGN(hits, reused_read->Read(*plan_before));
    ASSERT_EQ(ToRows(*hits), Rows({{0, 9}}));

    ASSERT_OK_AND_ASSIGN(hits, bound_vector->ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2}}));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HybridSearchBuilder> bound_hybrid,
                         table_->NewHybridSearchBuilder());
    bound_hybrid->AddVectorRoute("vec", {1}, kInnerProduct, 1)
        .AddFullTextRoute("content", "lake", 1)
        .WithRanker(RankerType::MRR)
        .SetLimit(1);
    ASSERT_OK_AND_ASSIGN(hits, bound_hybrid->ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2}}));
    ASSERT_OK_AND_ASSIGN(
        hits, bound_hybrid->SetOptions({{Options::SCAN_SNAPSHOT_ID, "3"}}).ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2}}));
    ASSERT_OK_AND_ASSIGN(hits, bound_hybrid
                                   ->SetOptions({{Options::SCAN_SNAPSHOT_ID, "3"},
                                                 {Options::DELETION_VECTORS_ENABLED, "false"}})
                                   .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{0, 2}}));

    auto dv_disabled_opts = schema1->Options();
    dv_disabled_opts[Options::DELETION_VECTORS_ENABLED] = "false";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema2,
                         TableSchema::Create(2, schema1->LogicalArrowSchema(),
                                             schema1->PartitionKeys(), {}, dv_disabled_opts));
    ASSERT_OK_AND_ASSIGN(std::string schema2_json, schema2->ToJsonString());
    ASSERT_OK(
        fs->AtomicStore(PathUtil::JoinPath(schemas.SchemaDirectory(), "schema-2"), schema2_json));
    ASSERT_OK_AND_ASSIGN(
        hits,
        VectorSearchBuilder(path_).SetQuery("vec", {1}, kInnerProduct).SetLimit(2).ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2}}));
    ASSERT_OK_AND_ASSIGN(hits, HybridSearchBuilder(path_)
                                   .AddVectorRoute("vec", {1}, kInnerProduct, 2)
                                   .AddFullTextRoute("content", "lake", 2)
                                   .WithRanker(RankerType::MRR)
                                   .SetLimit(2)
                                   .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2.0f}}));
    ASSERT_OK_AND_ASSIGN(hits, VectorSearchBuilder(path_)
                                   .SetOptions({{Options::DELETION_VECTORS_ENABLED, "false"}})
                                   .SetQuery("vec", {1}, kInnerProduct)
                                   .SetLimit(2)
                                   .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{0, 9}, {1, 2}}));

    ASSERT_OK_AND_ASSIGN(
        hits, FullTextSearchBuilder(path_).SetQuery("content", "lake").SetLimit(2).ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2}}));
    FullTextSearchBuilder standalone_ft(path_);
    standalone_ft.SetQuery("content", "lake").SetLimit(2);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextScan> standalone_ft_scan,
                         standalone_ft.NewFullTextScan());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FullTextScan::Plan> standalone_ft_plan,
                         standalone_ft_scan->CreatePlan());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextRead> standalone_ft_read,
                         standalone_ft.NewFullTextRead());
    ASSERT_OK_AND_ASSIGN(hits, standalone_ft_read->Read(*standalone_ft_plan));
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2}}));
    ASSERT_EQ(standalone_ft_plan->Splits().size(), 1u);
    ASSERT_OK_AND_ASSIGN(
        std::string serialized_ft_split,
        FullTextSearchSplit::Serialize(standalone_ft_plan->Splits()[0], GetDefaultPool()));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<FullTextSearchSplit> roundtripped_ft_split,
        FullTextSearchSplit::Deserialize(serialized_ft_split.data(), serialized_ft_split.size(),
                                         GetDefaultPool()));
    auto roundtripped_impl =
        std::dynamic_pointer_cast<IndexFullTextSearchSplitImpl>(roundtripped_ft_split);
    ASSERT_TRUE(roundtripped_impl);
    ASSERT_EQ(roundtripped_impl->SchemaId(), 2);
    ASSERT_EQ(roundtripped_impl->SnapshotSchemaId(), 1);
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<FullTextSearchSplit> legacy_v3_split,
        IndexFullTextSearchSplitImpl::Create(
            roundtripped_impl->SnapshotId(), roundtripped_impl->ColumnName(),
            roundtripped_impl->RowRangeStart(), roundtripped_impl->RowRangeEnd(),
            roundtripped_impl->FullTextIndexFiles(), roundtripped_impl->SearchRowRanges(),
            roundtripped_impl->ScalarIndexFiles(), roundtripped_impl->SchemaId()));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<FullTextSearchSplit> legacy_v3_schema0_split,
        IndexFullTextSearchSplitImpl::Create(
            roundtripped_impl->SnapshotId(), roundtripped_impl->ColumnName(),
            roundtripped_impl->RowRangeStart(), roundtripped_impl->RowRangeEnd(),
            roundtripped_impl->FullTextIndexFiles(), roundtripped_impl->SearchRowRanges(),
            roundtripped_impl->ScalarIndexFiles(), /*schema_id=*/0));
    ASSERT_OK_AND_ASSIGN(hits, standalone_ft_read->Read({legacy_v3_schema0_split}));
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2}}));

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<FullTextSearchSplit> mismatched_snapshot_schema_split,
        IndexFullTextSearchSplitImpl::Create(
            roundtripped_impl->SnapshotId(), roundtripped_impl->ColumnName(),
            roundtripped_impl->RowRangeStart(), roundtripped_impl->RowRangeEnd(),
            roundtripped_impl->FullTextIndexFiles(), roundtripped_impl->SearchRowRanges(),
            roundtripped_impl->ScalarIndexFiles(), roundtripped_impl->SchemaId(),
            /*snapshot_schema_id=*/0));
    ASSERT_NOK_WITH_MSG(
        standalone_ft_read->Read({roundtripped_ft_split, mismatched_snapshot_schema_split}),
        "planned with snapshot schemas 1 and 0");

    ASSERT_OK_AND_ASSIGN(hits, FullTextSearchBuilder(path_)
                                   .SetOptions({{Options::DELETION_VECTORS_ENABLED, "false"}})
                                   .SetQuery("content", "lake")
                                   .SetLimit(2)
                                   .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{0, 9}, {1, 2}}));

    FullTextSearchBuilder snap2_ft(path_);
    snap2_ft.SetOptions({{Options::SCAN_SNAPSHOT_ID, "2"}}).SetQuery("content", "lake").SetLimit(2);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextScan> snap2_ft_scan, snap2_ft.NewFullTextScan());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FullTextScan::Plan> snap2_ft_plan,
                         snap2_ft_scan->CreatePlan());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextRead> snap2_ft_read, snap2_ft.NewFullTextRead());

    SnapshotManager snap_manager(fs, path_);
    ASSERT_OK(fs->Delete(snap_manager.SnapshotPath(2)));
    ASSERT_OK_AND_ASSIGN(hits, snap2_ft_read->Read(*snap2_ft_plan));
    ASSERT_EQ(ToRows(*hits), Rows({{0, 9}, {1, 2}}));

    ASSERT_OK_AND_ASSIGN(Snapshot snap3, snap_manager.LoadSnapshot(3));
    std::string snap3_path = snap_manager.SnapshotPath(3);
    ASSERT_OK(fs->Delete(snap3_path));
    ASSERT_NOK_WITH_MSG(standalone_ft_read->Read(*standalone_ft_plan), "no longer exists");
    ASSERT_NOK_WITH_MSG(standalone_ft_read->Read({roundtripped_ft_split}), "no longer exists");
    ASSERT_NOK_WITH_MSG(standalone_ft_read->Read({legacy_v3_split}),
                        "cannot verify deletion-vector settings");
    ASSERT_NOK_WITH_MSG(standalone_ft_read->Read({legacy_v3_schema0_split}),
                        "cannot verify deletion-vector settings");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextRead> override_ft_read,
                         FullTextSearchBuilder(path_)
                             .SetOptions({{Options::DELETION_VECTORS_ENABLED, "false"}})
                             .SetQuery("content", "lake")
                             .SetLimit(2)
                             .NewFullTextRead());
    ASSERT_OK_AND_ASSIGN(hits, override_ft_read->Read({roundtripped_ft_split}));
    ASSERT_EQ(ToRows(*hits), Rows({{0, 9}, {1, 2}}));
    ASSERT_OK_AND_ASSIGN(hits, override_ft_read->Read({legacy_v3_split}));
    ASSERT_EQ(ToRows(*hits), Rows({{0, 9}, {1, 2}}));
    ASSERT_OK_AND_ASSIGN(hits, override_ft_read->Read({legacy_v3_schema0_split}));
    ASSERT_EQ(ToRows(*hits), Rows({{0, 9}, {1, 2}}));

    TagManager tag_manager(fs, path_);
    ASSERT_OK_AND_ASSIGN(std::string snap3_json, snap3.ToJsonString());
    ASSERT_OK(fs->WriteFile(tag_manager.TagPath("retain-snap3"), snap3_json, false));
    ASSERT_OK_AND_ASSIGN(hits, standalone_ft_read->Read({roundtripped_ft_split}));
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2}}));
    ASSERT_OK_AND_ASSIGN(hits, standalone_ft_read->Read({legacy_v3_schema0_split}));
    ASSERT_EQ(ToRows(*hits), Rows({{1, 2}}));
}

TEST_F(HybridSearchBuilderTest, FreshScanAndReadMatchAfterSameNameColumnReplacement) {
    ASSERT_OK(WriteRows(1, R"([[1,[1],"lake",0],[1,[2],"lake",1]])"));
    ASSERT_OK(CommitIndexes(1, 0, {1}, {1}, {}));

    auto fs = dir_->GetFileSystem();
    SchemaManager schemas(fs, path_);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> schema0, schemas.ReadSchema(0));
    auto replaced_schema = arrow::schema(
        {arrow::field("p", arrow::int32()), arrow::field("old_vec", arrow::list(arrow::float32())),
         arrow::field("content", arrow::utf8()), arrow::field("id", arrow::int32()),
         arrow::field("vec", arrow::fixed_size_list(arrow::float32(), 2))});
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TableSchema> schema1,
        TableSchema::Create(1, replaced_schema, schema0->PartitionKeys(), {}, schema0->Options()));
    ASSERT_OK_AND_ASSIGN(std::string schema1_json, schema1->ToJsonString());
    ASSERT_OK(
        fs->AtomicStore(PathUtil::JoinPath(schemas.SchemaDirectory(), "schema-1"), schema1_json));

    GlobalIndexMeta new_vec_meta(1, 1, 4, std::nullopt,
                                 std::make_shared<Bytes>(std::string({9}), GetDefaultPool().get()));
    auto new_vec_file = std::make_shared<IndexFileMeta>("hybrid-vector-test", "new-vec.index", 1, 1,
                                                        std::nullopt, std::nullopt, new_vec_meta);
    ASSERT_OK(CommitIndexes(1, 1, {}, {}, {}, {new_vec_file}));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorSearchBuilder> bound_vector,
                         table_->NewVectorSearchBuilder());
    bound_vector->SetQuery("vec", {1}, kInnerProduct).SetLimit(1);
    ASSERT_NOK_WITH_MSG(bound_vector->ExecuteLocal(),
                        "Vector query dimension 1 does not match column 'vec' dimension 2");
    ASSERT_NOK_WITH_MSG(bound_vector->NewVectorRead(),
                        "Vector query dimension 1 does not match column 'vec' dimension 2");

    auto replaced_list_schema = arrow::schema(
        {arrow::field("p", arrow::int32()), arrow::field("old_vec", arrow::list(arrow::float32())),
         arrow::field("content", arrow::utf8()), arrow::field("id", arrow::int32()),
         arrow::field("vec", arrow::list(arrow::float32()))});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema2,
                         TableSchema::Create(2, replaced_list_schema, schema0->PartitionKeys(), {},
                                             schema0->Options()));
    ASSERT_OK_AND_ASSIGN(std::string schema2_json, schema2->ToJsonString());
    ASSERT_OK(
        fs->AtomicStore(PathUtil::JoinPath(schemas.SchemaDirectory(), "schema-2"), schema2_json));
    ASSERT_OK(CommitIndexes(1, 1, {}, {1}, {}));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> local_hits,
                         bound_vector->ExecuteLocal());
    ASSERT_EQ(ToRows(*local_hits), Rows({{1, 9}}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorScan> scan, bound_vector->NewVectorScan());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<VectorScan::Plan> plan, scan->CreatePlan());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorRead> read, bound_vector->NewVectorRead());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> read_hits, read->Read(*plan));
    ASSERT_EQ(ToRows(*read_hits), Rows({{1, 9}}));

    auto appended_schema = arrow::schema(
        {arrow::field("p", arrow::int32()), arrow::field("old_vec", arrow::list(arrow::float32())),
         arrow::field("content", arrow::utf8()), arrow::field("id", arrow::int32()),
         arrow::field("vec", arrow::list(arrow::float32())),
         arrow::field("fixed_vec", arrow::fixed_size_list(arrow::float32(), 2))});
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TableSchema> schema3,
        TableSchema::Create(3, appended_schema, schema0->PartitionKeys(), {}, schema0->Options()));
    ASSERT_OK_AND_ASSIGN(std::string schema3_json, schema3->ToJsonString());
    ASSERT_OK(
        fs->AtomicStore(PathUtil::JoinPath(schemas.SchemaDirectory(), "schema-3"), schema3_json));
    GlobalIndexMeta fixed_vec_meta(
        1, 1, 5, std::nullopt, std::make_shared<Bytes>(std::string({7}), GetDefaultPool().get()));
    auto fixed_vec_file =
        std::make_shared<IndexFileMeta>("hybrid-vector-test", "fixed-vec-appended.index", 1, 1,
                                        std::nullopt, std::nullopt, fixed_vec_meta);
    ASSERT_OK(CommitIndexes(1, 3, {}, {}, {}, {fixed_vec_file}));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorSearchBuilder> appended_vector,
                         table_->NewVectorSearchBuilder());
    appended_vector->SetQuery("fixed_vec", {1, 2}, kInnerProduct).SetLimit(1);
    ASSERT_OK_AND_ASSIGN(local_hits, appended_vector->ExecuteLocal());
    ASSERT_EQ(ToRows(*local_hits), Rows({{1, 7}}));
    ASSERT_OK_AND_ASSIGN(scan, appended_vector->NewVectorScan());
    ASSERT_OK_AND_ASSIGN(plan, scan->CreatePlan());
    ASSERT_OK_AND_ASSIGN(read, appended_vector->NewVectorRead());
    ASSERT_OK_AND_ASSIGN(read_hits, read->Read(*plan));
    ASSERT_EQ(ToRows(*read_hits), Rows({{1, 7}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> path_hits,
                         VectorSearchBuilder(path_)
                             .SetQuery("fixed_vec", {1, 2}, kInnerProduct)
                             .SetLimit(1)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*path_hits), Rows({{1, 7}}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HybridSearchBuilder> appended_hybrid,
                         table_->NewHybridSearchBuilder());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hybrid_hits,
                         appended_hybrid->AddVectorRoute("fixed_vec", {1, 2}, kInnerProduct, 1)
                             .WithRanker(RankerType::MRR)
                             .SetLimit(1)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*hybrid_hits), Rows({{1, 1}}));
    appended_vector->SetQuery("fixed_vec", {1}, kInnerProduct).SetLimit(1);
    ASSERT_NOK_WITH_MSG(appended_vector->ExecuteLocal(),
                        "Vector query dimension 1 does not match column 'fixed_vec' dimension 2");
    ASSERT_NOK_WITH_MSG(appended_vector->NewVectorRead(),
                        "Vector query dimension 1 does not match column 'fixed_vec' dimension 2");
}

TEST_F(HybridSearchBuilderTest, PreservesExactOrMatchesWithProvenEmptyBranch) {
    ASSERT_OK_AND_ASSIGN(auto data_msgs,
                         WriteRows(1, R"([[1,[9],"lake",0],[1,[4],"paimon beta",1]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9, 4}, {8, 3}, {}));
    ASSERT_OK(CommitBTreeIndexes({"id", "content"}, Range(0, 1)));

    auto id_eq_0 = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(0));
    auto id_eq_1 = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(1));
    auto id_eq_8 = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(8));
    auto content_eq = PredicateBuilder::Equal(2, "content", FieldType::STRING,
                                              Literal(FieldType::STRING, "paimon beta", 11));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> content_contains,
                         PredicateBuilder::Contains(2, "content", FieldType::STRING,
                                                    Literal(FieldType::STRING, "beta", 4)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> empty_eq_branch,
                         PredicateBuilder::And({id_eq_8, content_eq}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> empty_contains_branch,
                         PredicateBuilder::And({content_contains, id_eq_8}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> nonempty_contains_branch,
                         PredicateBuilder::And({content_contains, id_eq_1}));

    std::vector<std::shared_ptr<Predicate>> exact_filters;
    for (const auto& empty_branch : {empty_eq_branch, empty_contains_branch}) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> left_empty,
                             PredicateBuilder::Or({empty_branch, id_eq_0}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> right_empty,
                             PredicateBuilder::Or({id_eq_0, empty_branch}));
        exact_filters.push_back(std::move(left_empty));
        exact_filters.push_back(std::move(right_empty));
    }
    for (const auto& filter : exact_filters) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> vec_hits,
                             VectorSearchBuilder(path_)
                                 .WithFilter(filter)
                                 .SetQuery("vec", {1}, kInnerProduct)
                                 .SetLimit(2)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*vec_hits), Rows({{0, 9}}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> ft_hits,
                             FullTextSearchBuilder(path_)
                                 .WithFilter(filter)
                                 .SetQuery("content", "lake")
                                 .SetLimit(2)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*ft_hits), Rows({{0, 8}}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hybrid_hits,
                             HybridSearchBuilder(path_)
                                 .WithFilter(filter)
                                 .AddVectorRoute("vec", {1}, kInnerProduct, 2)
                                 .AddFullTextRoute("content", "lake", 2)
                                 .WithRanker(RankerType::MRR)
                                 .SetLimit(2)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*hybrid_hits), Rows({{0, 2}}));
    }

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> partial_control,
                         PredicateBuilder::Or({id_eq_0, nonempty_contains_branch}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> unrefined_vec,
                         VectorSearchBuilder(path_)
                             .WithFilter(partial_control)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(2)
                             .ExecuteLocal());
    ASSERT_TRUE(ToRows(*unrefined_vec).empty());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> unrefined_ft,
                         FullTextSearchBuilder(path_)
                             .WithFilter(partial_control)
                             .SetQuery("content", "lake")
                             .SetLimit(2)
                             .ExecuteLocal());
    ASSERT_TRUE(ToRows(*unrefined_ft).empty());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> refined_hybrid,
                         HybridSearchBuilder(path_)
                             .WithFilter(partial_control)
                             .SetOptions({{Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, "true"}})
                             .AddVectorRoute("vec", {1}, kInnerProduct, 2)
                             .AddFullTextRoute("content", "lake", 2)
                             .WithRanker(RankerType::MRR)
                             .SetLimit(2)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*refined_hybrid), Rows({{0, 2}, {1, 1}}));

    ASSERT_OK(CommitDeletionVector(data_msgs[0], {1}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> deleted_left_or,
                         PredicateBuilder::Or({nonempty_contains_branch, id_eq_0}));
    for (const auto& filter : {partial_control, deleted_left_or}) {
        for (const char* refine : {"false", "true"}) {
            const std::map<std::string, std::string> opts = {
                {Options::DELETION_VECTORS_ENABLED, "true"},
                {Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, refine}};
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> vec_hits,
                                 VectorSearchBuilder(path_)
                                     .SetOptions(opts)
                                     .WithFilter(filter)
                                     .SetQuery("vec", {1}, kInnerProduct)
                                     .SetLimit(2)
                                     .ExecuteLocal());
            ASSERT_EQ(ToRows(*vec_hits), Rows({{0, 9}}));
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> ft_hits,
                                 FullTextSearchBuilder(path_)
                                     .SetOptions(opts)
                                     .WithFilter(filter)
                                     .SetQuery("content", "lake")
                                     .SetLimit(2)
                                     .ExecuteLocal());
            ASSERT_EQ(ToRows(*ft_hits), Rows({{0, 8}}));
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hybrid_hits,
                                 HybridSearchBuilder(path_)
                                     .SetOptions(opts)
                                     .WithFilter(filter)
                                     .AddVectorRoute("vec", {1}, kInnerProduct, 2)
                                     .AddFullTextRoute("content", "lake", 2)
                                     .WithRanker(RankerType::MRR)
                                     .SetLimit(2)
                                     .ExecuteLocal());
            ASSERT_EQ(ToRows(*hybrid_hits), Rows({{0, 2}}));
        }
    }
}

TEST_F(HybridSearchBuilderTest, PreservesExactOrMatchesOutsideRankingRange) {
    ASSERT_OK(WriteRows(1, R"([[1,[9],"lake",0],[1,[4],"paimon beta",1]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9}, {8}, {}));
    ASSERT_OK(CommitBTreeIndexes({"id", "content"}, Range(0, 1)));

    auto id_eq_0 = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(0));
    auto id_eq_1 = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(1));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> content_contains,
                         PredicateBuilder::Contains(2, "content", FieldType::STRING,
                                                    Literal(FieldType::STRING, "beta", 4)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> out_of_range_branch,
                         PredicateBuilder::And({id_eq_1, content_contains}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_right,
                         PredicateBuilder::Or({id_eq_0, out_of_range_branch}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_left,
                         PredicateBuilder::Or({out_of_range_branch, id_eq_0}));
    for (const auto& filter : {or_right, or_left}) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> vec_hits,
                             VectorSearchBuilder(path_)
                                 .WithFilter(filter)
                                 .SetQuery("vec", {1}, kInnerProduct)
                                 .SetLimit(2)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*vec_hits), Rows({{0, 9}}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> ft_hits,
                             FullTextSearchBuilder(path_)
                                 .WithFilter(filter)
                                 .SetQuery("content", "lake")
                                 .SetLimit(2)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*ft_hits), Rows({{0, 8}}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hybrid_hits,
                             HybridSearchBuilder(path_)
                                 .WithFilter(filter)
                                 .AddVectorRoute("vec", {1}, kInnerProduct, 2)
                                 .AddFullTextRoute("content", "lake", 2)
                                 .WithRanker(RankerType::MRR)
                                 .SetLimit(2)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*hybrid_hits), Rows({{0, 2}}));
    }

    ASSERT_OK(WriteRows(1, R"([[1,[5],"paimon beta",2]])"));
    ASSERT_OK(CommitIndexes(1, 2, {}, {5}, {}));
    auto id_eq_2 = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(2));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> unindexed_gap_branch,
                         PredicateBuilder::And({id_eq_2, content_contains}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> gap_or_right,
                         PredicateBuilder::Or({id_eq_0, unindexed_gap_branch}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> gap_or_left,
                         PredicateBuilder::Or({unindexed_gap_branch, id_eq_0}));
    for (const auto& filter : {gap_or_right, gap_or_left}) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> full_ft_hits,
                             FullTextSearchBuilder(path_)
                                 .AddOption(Options::SCALAR_INDEX_PREFILTER_SEARCH_MODE, "full")
                                 .WithFilter(filter)
                                 .SetQuery("content", "lake")
                                 .SetLimit(3)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*full_ft_hits), Rows({{0, 8}, {2, 5}}));
    }
}

TEST_F(HybridSearchBuilderTest, SkipsDeclinedDeletedScalarShard) {
    ASSERT_OK(WriteRows(1, R"([
        [1,[1],"lake",0],
        [1,[2],"lake",2],[1,[3],"lake",3],[1,[4],"lake",4],[1,[5],"lake",5],[1,[6],"lake",6],
        [1,[7],"lake",7],[1,[8],"lake",8],[1,[9],"lake",9],[1,[10],"lake",10],[1,[11],"lake",11]
    ])"));
    ASSERT_OK_AND_ASSIGN(auto deleted_msgs,
                         WriteRows(1, R"([[1,[12],"lake",12],[1,[13],"lake",13]])"));
    ASSERT_OK(CommitIndexes(1, 0, {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11},
                            {9, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}, {}));
    ASSERT_OK(CommitIndexes(1, 11, {12, 13}, {1, 1}, {}));
    ASSERT_OK(CommitScalarIndexes({"id"}, "btree", Range(0, 10)));
    ASSERT_OK(CommitScalarIndexes({"id"}, "bitmap", Range(11, 12)));

    auto id_eq_0 = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(0));
    auto id_ge_1 = PredicateBuilder::GreaterOrEqual(3, "id", FieldType::INT, Literal(1));
    auto id_le_1 = PredicateBuilder::LessOrEqual(3, "id", FieldType::INT, Literal(1));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> range_branch,
                         PredicateBuilder::And({id_ge_1, id_le_1}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_right,
                         PredicateBuilder::Or({id_eq_0, range_branch}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_left,
                         PredicateBuilder::Or({range_branch, id_eq_0}));
    const std::map<std::string, std::string> opts = {{Options::DELETION_VECTORS_ENABLED, "true"},
                                                     {"bitmap-index.fallback-scan-max-size", "0B"}};

    for (const auto& filter : {or_right, or_left}) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> live_vec_hits,
                             VectorSearchBuilder(path_)
                                 .SetOptions(opts)
                                 .WithFilter(filter)
                                 .SetQuery("vec", {1}, kInnerProduct)
                                 .SetLimit(1)
                                 .ExecuteLocal());
        ASSERT_TRUE(ToRows(*live_vec_hits).empty());
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> live_ft_hits,
                             FullTextSearchBuilder(path_)
                                 .SetOptions(opts)
                                 .WithFilter(filter)
                                 .SetQuery("content", "lake")
                                 .SetLimit(1)
                                 .ExecuteLocal());
        ASSERT_TRUE(ToRows(*live_ft_hits).empty());
    }

    ASSERT_OK(CommitDeletionVector(deleted_msgs[0], {0, 1}));
    for (const auto& filter : {or_right, or_left}) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> vec_hits,
                             VectorSearchBuilder(path_)
                                 .SetOptions(opts)
                                 .WithFilter(filter)
                                 .SetQuery("vec", {1}, kInnerProduct)
                                 .SetLimit(1)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*vec_hits), Rows({{0, 1}}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> ft_hits,
                             FullTextSearchBuilder(path_)
                                 .SetOptions(opts)
                                 .WithFilter(filter)
                                 .SetQuery("content", "lake")
                                 .SetLimit(1)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*ft_hits), Rows({{0, 9}}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hybrid_hits,
                             HybridSearchBuilder(path_)
                                 .SetOptions(opts)
                                 .WithFilter(filter)
                                 .AddVectorRoute("vec", {1}, kInnerProduct, 1)
                                 .AddFullTextRoute("content", "lake", 1)
                                 .WithRanker(RankerType::MRR)
                                 .SetLimit(1)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*hybrid_hits), Rows({{0, 2}}));
    }
}

TEST_F(HybridSearchBuilderTest, IgnoresDeletedOnlyScalarIndexInConjunct) {
    ASSERT_OK(WriteRows(1, R"([[1,[9],"lake alpha",0]])"));
    ASSERT_OK_AND_ASSIGN(auto deleted_msgs, WriteRows(1, R"([[1,[4],"lake beta",1]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9, 4}, {8, 3}, {}));
    ASSERT_OK(CommitBTreeIndexes({"id"}, Range(1, 1)));
    ASSERT_OK(CommitBTreeIndexes({"content"}, Range(0, 1)));

    auto id_eq_0 = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(0));
    auto content_eq = PredicateBuilder::Equal(2, "content", FieldType::STRING,
                                              Literal(FieldType::STRING, "lake alpha", 10));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> filter,
                         PredicateBuilder::And({id_eq_0, content_eq}));
    const std::map<std::string, std::string> opts = {
        {Options::DELETION_VECTORS_ENABLED, "true"},
        {Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, "true"}};

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> live_vec_hits,
                         VectorSearchBuilder(path_)
                             .SetOptions(opts)
                             .WithFilter(filter)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(1)
                             .ExecuteLocal());
    ASSERT_TRUE(ToRows(*live_vec_hits).empty());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> live_ft_hits,
                         FullTextSearchBuilder(path_)
                             .SetOptions(opts)
                             .WithFilter(filter)
                             .SetQuery("content", "lake")
                             .SetLimit(1)
                             .ExecuteLocal());
    ASSERT_TRUE(ToRows(*live_ft_hits).empty());

    ASSERT_OK(CommitDeletionVector(deleted_msgs[0], {0}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> vec_hits,
                         VectorSearchBuilder(path_)
                             .SetOptions(opts)
                             .WithFilter(filter)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(1)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*vec_hits), Rows({{0, 9}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> ft_hits,
                         FullTextSearchBuilder(path_)
                             .SetOptions(opts)
                             .WithFilter(filter)
                             .SetQuery("content", "lake")
                             .SetLimit(1)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*ft_hits), Rows({{0, 8}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hybrid_hits,
                         HybridSearchBuilder(path_)
                             .SetOptions(opts)
                             .WithFilter(filter)
                             .AddVectorRoute("vec", {1}, kInnerProduct, 1)
                             .AddFullTextRoute("content", "lake", 1)
                             .WithRanker(RankerType::MRR)
                             .SetLimit(1)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*hybrid_hits), Rows({{0, 2}}));

    ASSERT_OK(WriteRows(1, R"([[1,[5],"lake gamma",2]])"));
    ASSERT_OK(CommitIndexes(1, 2, {5}, {4}, {}));
    ASSERT_OK(CommitBTreeIndexes({"content"}, Range(2, 2)));
    auto gamma_eq = PredicateBuilder::Equal(2, "content", FieldType::STRING,
                                            Literal(FieldType::STRING, "lake gamma", 10));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_right,
                         PredicateBuilder::Or({gamma_eq, filter}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> or_left,
                         PredicateBuilder::Or({filter, gamma_eq}));
    for (const auto& or_filter : {or_right, or_left}) {
        ASSERT_OK_AND_ASSIGN(vec_hits, VectorSearchBuilder(path_)
                                           .SetOptions(opts)
                                           .WithFilter(or_filter)
                                           .SetQuery("vec", {1}, kInnerProduct)
                                           .SetLimit(2)
                                           .ExecuteLocal());
        ASSERT_EQ(ToRows(*vec_hits), Rows({{0, 9}, {2, 5}}));
        ASSERT_OK_AND_ASSIGN(ft_hits, FullTextSearchBuilder(path_)
                                          .SetOptions(opts)
                                          .WithFilter(or_filter)
                                          .SetQuery("content", "lake")
                                          .SetLimit(2)
                                          .ExecuteLocal());
        ASSERT_EQ(ToRows(*ft_hits), Rows({{0, 8}, {2, 4}}));
        ASSERT_OK_AND_ASSIGN(hybrid_hits, HybridSearchBuilder(path_)
                                              .SetOptions(opts)
                                              .WithFilter(or_filter)
                                              .AddVectorRoute("vec", {1}, kInnerProduct, 2)
                                              .AddFullTextRoute("content", "lake", 2)
                                              .WithRanker(RankerType::MRR)
                                              .SetLimit(2)
                                              .ExecuteLocal());
        ASSERT_EQ(ToRows(*hybrid_hits), Rows({{0, 2}, {2, 1}}));
    }
}

TEST_F(HybridSearchBuilderTest, KeepsScalarCoverageWhenPruningVectorShards) {
    ASSERT_OK(WriteRows(1, R"([[1,[9],"lake alpha",10],[1,[3],"lake beta",0]])"));
    ASSERT_OK(WriteRows(1, R"([[1,[2],"lake gamma",20]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9, 3}, {8, 2}, {}));
    ASSERT_OK(CommitIndexes(1, 2, {2}, {1}, {}));
    ASSERT_OK(CommitBTreeIndexes({"content"}, Range(0, 2)));
    ASSERT_OK(CommitBTreeIndexes({"id"}, Range(1, 1)));
    ASSERT_OK(CommitScalarIndexes({"id"}, "bitmap", Range(2, 2)));

    auto id_ge_1 = PredicateBuilder::GreaterOrEqual(3, "id", FieldType::INT, Literal(1));
    auto content_eq = PredicateBuilder::Equal(2, "content", FieldType::STRING,
                                              Literal(FieldType::STRING, "lake alpha", 10));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> and_left,
                         PredicateBuilder::And({id_ge_1, content_eq}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> and_right,
                         PredicateBuilder::And({content_eq, id_ge_1}));
    for (const char* dv_enabled : {"false", "true"}) {
        const std::map<std::string, std::string> opts = {
            {Options::DELETION_VECTORS_ENABLED, dv_enabled},
            {Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, "true"},
            {"bitmap-index.fallback-scan-max-size", "0B"}};
        for (const auto& filter : {and_left, and_right}) {
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> vec_hits,
                                 VectorSearchBuilder(path_)
                                     .SetOptions(opts)
                                     .WithFilter(filter)
                                     .SetQuery("vec", {1}, kInnerProduct)
                                     .SetLimit(1)
                                     .ExecuteLocal());
            ASSERT_EQ(ToRows(*vec_hits), Rows({{0, 9}}));
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> ft_hits,
                                 FullTextSearchBuilder(path_)
                                     .SetOptions(opts)
                                     .WithFilter(filter)
                                     .SetQuery("content", "lake")
                                     .SetLimit(1)
                                     .ExecuteLocal());
            ASSERT_EQ(ToRows(*ft_hits), Rows({{0, 8}}));
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hybrid_hits,
                                 HybridSearchBuilder(path_)
                                     .SetOptions(opts)
                                     .WithFilter(filter)
                                     .AddVectorRoute("vec", {1}, kInnerProduct, 1)
                                     .AddFullTextRoute("content", "lake", 1)
                                     .WithRanker(RankerType::MRR)
                                     .SetLimit(1)
                                     .ExecuteLocal());
            ASSERT_EQ(ToRows(*hybrid_hits), Rows({{0, 2}}));
        }
    }
}

TEST_F(HybridSearchBuilderTest, SkipsDeletedOnlyScalarFileBeforeOpening) {
    class TestStatusDetail : public StatusDetail {
     public:
        const char* type_id() const override {
            return "hybrid_test_detail";
        }
        std::string ToString() const override {
            return "scalar-io-detail";
        }
    };

    class FailingOpenFileSystem : public LocalFileSystem {
     public:
        FailingOpenFileSystem(std::string target_name, std::shared_ptr<StatusDetail> detail)
            : target_name_(std::move(target_name)), detail_(std::move(detail)) {}

        Result<std::unique_ptr<InputStream>> Open(const std::string& path) const override {
            if (PathUtil::GetName(path) == target_name_) {
                open_count_.fetch_add(1);
                return Status::IOError("injected scalar open failure").WithDetail(detail_);
            }
            return LocalFileSystem::Open(path);
        }

        int32_t OpenCount() const {
            return open_count_.load();
        }
        void Reset() {
            open_count_.store(0);
        }

     private:
        std::string target_name_;
        std::shared_ptr<StatusDetail> detail_;
        mutable std::atomic<int32_t> open_count_{0};
    };

    ASSERT_OK(WriteRows(1, R"([[1,[9],"lake",0]])"));
    ASSERT_OK_AND_ASSIGN(auto deleted_msgs,
                         WriteRows(1, R"([[1,[4],"lake",-1],[1,[5],"lake",1]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9, 4, 5}, {8, 3, 2}, {}));
    ASSERT_OK(CommitBTreeIndexes({"id"}, Range(0, 0)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> committed_btree_files,
                         CommitBTreeIndexes({"id"}, Range(1, 2)));
    ASSERT_EQ(committed_btree_files.size(), 1u);

    auto expected_detail = std::make_shared<TestStatusDetail>();
    auto failing_fs =
        std::make_shared<FailingOpenFileSystem>(committed_btree_files[0], expected_detail);
    auto filter = PredicateBuilder::GreaterOrEqual(3, "id", FieldType::INT, Literal(0));
    const std::map<std::string, std::string> opts = {{Options::DELETION_VECTORS_ENABLED, "true"}};

    auto assert_propagated_io_error = [&](const Status& status) {
        ASSERT_TRUE(status.IsIOError());
        ASSERT_EQ(status.detail(), expected_detail);
        ASSERT_NE(status.ToString().find("Scalar prefilter failed for snapshot"),
                  std::string::npos);
        ASSERT_NE(status.ToString().find("column 'id' over rows [1, 2]"), std::string::npos);
        ASSERT_NE(status.ToString().find("injected scalar open failure"), std::string::npos);
    };

    assert_propagated_io_error(VectorSearchBuilder(path_)
                                   .WithFileSystem(failing_fs)
                                   .SetOptions(opts)
                                   .WithFilter(filter)
                                   .SetQuery("vec", {1}, kInnerProduct)
                                   .SetLimit(1)
                                   .ExecuteLocal()
                                   .status());
    ASSERT_GT(failing_fs->OpenCount(), 0);
    assert_propagated_io_error(FullTextSearchBuilder(path_)
                                   .WithFileSystem(failing_fs)
                                   .SetOptions(opts)
                                   .WithFilter(filter)
                                   .SetQuery("content", "lake")
                                   .SetLimit(1)
                                   .ExecuteLocal()
                                   .status());
    assert_propagated_io_error(HybridSearchBuilder(path_)
                                   .WithFileSystem(failing_fs)
                                   .SetOptions(opts)
                                   .WithFilter(filter)
                                   .AddVectorRoute("vec", {1}, kInnerProduct, 1)
                                   .AddFullTextRoute("content", "lake", 1)
                                   .WithRanker(RankerType::MRR)
                                   .SetLimit(1)
                                   .ExecuteLocal()
                                   .status());

    ASSERT_OK(CommitDeletionVector(deleted_msgs[0], {0, 1}));
    failing_fs->Reset();

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> vec_hits,
                         VectorSearchBuilder(path_)
                             .WithFileSystem(failing_fs)
                             .SetOptions(opts)
                             .WithFilter(filter)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(1)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*vec_hits), Rows({{0, 9}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> ft_hits,
                         FullTextSearchBuilder(path_)
                             .WithFileSystem(failing_fs)
                             .SetOptions(opts)
                             .WithFilter(filter)
                             .SetQuery("content", "lake")
                             .SetLimit(1)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*ft_hits), Rows({{0, 8}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hybrid_hits,
                         HybridSearchBuilder(path_)
                             .WithFileSystem(failing_fs)
                             .SetOptions(opts)
                             .WithFilter(filter)
                             .AddVectorRoute("vec", {1}, kInnerProduct, 1)
                             .AddFullTextRoute("content", "lake", 1)
                             .WithRanker(RankerType::MRR)
                             .SetLimit(1)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*hybrid_hits), Rows({{0, 2}}));
    ASSERT_EQ(failing_fs->OpenCount(), 0);
}

TEST_F(HybridSearchBuilderTest, LimitsDvReadsToScalarCoverageAndReusesOnFallback) {
    class CountingDvFileSystem : public LocalFileSystem {
     public:
        Result<std::unique_ptr<InputStream>> Open(const std::string& path) const override {
            const std::string name = PathUtil::GetName(path);
            {
                std::lock_guard<std::mutex> lock(mu_);
                ++open_counts_[name];
                if (fail_name_ == name) {
                    return Status::IOError("injected dv open failure");
                }
            }
            return LocalFileSystem::Open(path);
        }

        void SetFailFile(const std::string& name) {
            std::lock_guard<std::mutex> lock(mu_);
            fail_name_ = name;
        }
        int32_t OpenCount(const std::string& name) const {
            std::lock_guard<std::mutex> lock(mu_);
            auto it = open_counts_.find(name);
            return it == open_counts_.end() ? 0 : it->second;
        }
        void Reset() {
            std::lock_guard<std::mutex> lock(mu_);
            open_counts_.clear();
        }

     private:
        mutable std::mutex mu_;
        std::string fail_name_;
        mutable std::map<std::string, int32_t> open_counts_;
    };

    ASSERT_OK_AND_ASSIGN(auto first_msgs, WriteRows(1, R"([[1,[9],"lake",0],[1,[1],"lake",1]])"));
    ASSERT_OK_AND_ASSIGN(auto second_msgs, WriteRows(1, R"([[1,[6],"lake",2],[1,[2],"lake",3]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9, 1, 6, 2}, {9, 1, 6, 2}, {}));
    ASSERT_OK(CommitDeletionVector(first_msgs[0], {1}));
    ASSERT_OK(CommitDeletionVector(second_msgs[0], {1}));

    const std::map<std::string, std::string> dv_opts = {
        {Options::DELETION_VECTORS_ENABLED, "true"}, {"bitmap-index.fallback-scan-max-size", "0B"}};
    ScanContextBuilder dv_scan_builder(path_);
    dv_scan_builder.WithFileSystem(dir_->GetFileSystem()).SetOptions(dv_opts);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> dv_scan_ctx, dv_scan_builder.Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> dv_table_scan,
                         TableScan::Create(std::move(dv_scan_ctx)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> dv_plan, dv_table_scan->CreatePlan());
    ASSERT_EQ(dv_plan->Splits().size(), 1u);
    auto dv_split = std::dynamic_pointer_cast<DataSplitImpl>(dv_plan->Splits()[0]);
    ASSERT_TRUE(dv_split);
    std::string first_dv_name;
    std::string second_dv_name;
    for (size_t i = 0; i < dv_split->DataFiles().size(); ++i) {
        ASSERT_TRUE(dv_split->DeletionFiles()[i].has_value());
        if (dv_split->DataFiles()[i]->first_row_id == 0) {
            first_dv_name = PathUtil::GetName(dv_split->DeletionFiles()[i]->path);
        } else if (dv_split->DataFiles()[i]->first_row_id == 2) {
            second_dv_name = PathUtil::GetName(dv_split->DeletionFiles()[i]->path);
        }
    }
    ASSERT_FALSE(first_dv_name.empty());
    ASSERT_FALSE(second_dv_name.empty());
    ASSERT_NE(first_dv_name, second_dv_name);

    auto counting_fs = std::make_shared<CountingDvFileSystem>();
    auto id_ge_0 = PredicateBuilder::GreaterOrEqual(3, "id", FieldType::INT, Literal(0));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> unindexed_hits,
                         VectorSearchBuilder(path_)
                             .WithFileSystem(counting_fs)
                             .SetOptions(dv_opts)
                             .WithFilter(id_ge_0)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(2)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*unindexed_hits), Rows({{0, 9}, {2, 6}}));
    const int32_t baseline_first_dv_opens = counting_fs->OpenCount(first_dv_name);
    ASSERT_GT(baseline_first_dv_opens, 0);

    ASSERT_OK(CommitScalarIndexes({"id"}, "bitmap", Range(0, 1)));

    counting_fs->Reset();
    counting_fs->SetFailFile(second_dv_name);
    auto id_eq_0 = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(0));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> exact_hits,
                         VectorSearchBuilder(path_)
                             .WithFileSystem(counting_fs)
                             .SetOptions(dv_opts)
                             .WithFilter(id_eq_0)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(1)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*exact_hits), Rows({{0, 9}}));
    ASSERT_EQ(counting_fs->OpenCount(second_dv_name), 0);

    counting_fs->SetFailFile("");
    counting_fs->Reset();
    auto id_ge_2 = PredicateBuilder::GreaterOrEqual(3, "id", FieldType::INT, Literal(2));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> fallback_hits,
                         VectorSearchBuilder(path_)
                             .WithFileSystem(counting_fs)
                             .SetOptions(dv_opts)
                             .WithFilter(id_ge_2)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(1)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*fallback_hits), Rows({{2, 6}}));
    ASSERT_GT(counting_fs->OpenCount(second_dv_name), 0);

    counting_fs->Reset();
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> partial_fallback_hits,
                         VectorSearchBuilder(path_)
                             .WithFileSystem(counting_fs)
                             .SetOptions(dv_opts)
                             .WithFilter(id_ge_0)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(2)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*partial_fallback_hits), Rows({{0, 9}, {2, 6}}));
    ASSERT_EQ(counting_fs->OpenCount(first_dv_name), baseline_first_dv_opens);
}

TEST_F(HybridSearchBuilderTest, RejectsNonDataEvolutionTables) {
    ASSERT_NOK_WITH_MSG(VectorSearchBuilder(path_)
                            .SetOptions({{Options::DATA_EVOLUTION_ENABLED, "false"}})
                            .SetQuery("vec", {1}, kInnerProduct)
                            .SetLimit(1)
                            .ExecuteLocal(),
                        "Vector search requires a data-evolution table");
    ASSERT_NOK_WITH_MSG(HybridSearchBuilder(path_)
                            .SetOptions({{Options::ROW_TRACKING_ENABLED, "false"}})
                            .AddVectorRoute("vec", {1}, kInnerProduct, 1)
                            .SetLimit(1)
                            .ExecuteLocal(),
                        "Hybrid search requires a data-evolution table");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Catalog> catalog, Catalog::Create(dir_->Str(), {}));
    const Identifier append_name("db", "tracked_append");
    ArrowSchema append_c_schema;
    ASSERT_TRUE(arrow::ExportSchema(*arrow::schema(row_type_->fields()), &append_c_schema).ok());
    ASSERT_OK(catalog->CreateTable(
        append_name, &append_c_schema, {"p"}, {},
        {{Options::FILE_FORMAT, "parquet"}, {Options::ROW_TRACKING_ENABLED, "true"}}, false));
    ASSERT_OK_AND_ASSIGN(table_, catalog->GetTable(append_name));
    path_ = table_->GetRootPath();
    ASSERT_OK(WriteRows(1, R"([[1,[9],"lake",42],[1,[1],"sand",1]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9, 1}, {7, 2}, {}));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HybridSearchBuilder> hybrid,
                         table_->NewHybridSearchBuilder());
    ASSERT_NOK_WITH_MSG(hybrid->AddVectorRoute("vec", {1}, kInnerProduct, 1)
                            .AddFullTextRoute("content", "lake", 1)
                            .SetLimit(1)
                            .ExecuteLocal(),
                        "Hybrid search requires a data-evolution table");

    VectorSearchBuilder vector(path_);
    vector.SetQuery("vec", {1}, kInnerProduct).SetLimit(1);
    ASSERT_NOK_WITH_MSG(vector.NewVectorScan(), "Vector search requires a data-evolution table");
    ASSERT_NOK_WITH_MSG(vector.NewVectorRead(), "Vector search requires a data-evolution table");
    ASSERT_NOK_WITH_MSG(vector.ExecuteLocal(), "Vector search requires a data-evolution table");
    ASSERT_NOK_WITH_MSG(
        vector.SetOptions({{Options::DATA_EVOLUTION_ENABLED, "true"}}).ExecuteLocal(),
        "Vector search requires a data-evolution table");

    auto pk_schema = arrow::schema({arrow::field("id", arrow::int32(), false),
                                    arrow::field("vec", arrow::list(arrow::float32())),
                                    arrow::field("content", arrow::utf8())});
    ArrowSchema pk_c_schema;
    ASSERT_TRUE(arrow::ExportSchema(*pk_schema, &pk_c_schema).ok());
    const Identifier pk_name("db", "pk");
    ASSERT_OK(catalog->CreateTable(pk_name, &pk_c_schema, {}, {"id"},
                                   {{Options::FILE_FORMAT, "parquet"},
                                    {Options::BUCKET, "1"},
                                    {Options::DELETION_VECTORS_ENABLED, "true"},
                                    {Options::PK_VECTOR_INDEX_COLUMNS, "vec"},
                                    {"fields.vec.pk-vector.index.type", "lumina"}},
                                   false));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> pk_table, catalog->GetTable(pk_name));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<HybridSearchBuilder> pk_hybrid,
                         pk_table->NewHybridSearchBuilder());
    ASSERT_NOK_WITH_MSG(pk_hybrid->AddFullTextRoute("content", "lake", 1)
                            .AddVectorRoute("vec", {1}, kInnerProduct, 1)
                            .SetLimit(1)
                            .ExecuteLocal(),
                        "Hybrid search requires a data-evolution table");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<VectorSearchBuilder> pk_vector,
                         pk_table->NewVectorSearchBuilder());
    pk_vector->SetQuery("vec", {1}, kInnerProduct).SetLimit(1);
    ASSERT_NOK_WITH_MSG(pk_vector->NewVectorScan(),
                        "Vector search requires a data-evolution table");
    ASSERT_NOK_WITH_MSG(pk_vector->NewVectorRead(),
                        "Vector search requires a data-evolution table");
    ASSERT_NOK_WITH_MSG(pk_vector->ExecuteLocal(), "Vector search requires a data-evolution table");
}

TEST_F(HybridSearchBuilderTest, BitmapPatternPredicatesAreExactWhileMixedBitmapAndBTreeRefines) {
    ASSERT_OK(WriteRows(1, R"([[1,[9],"banner",0],[1,[8],"lake",1]])"));
    ASSERT_OK_AND_ASSIGN(auto shard2_msgs, WriteRows(1, R"([[1,[7],"sand",2],[1,[6],"stone",3]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9, 8}, {9, 8}, {}));
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> bitmap_files,
                         CommitScalarIndexes({"content"}, "bitmap", Range(0, 1)));
    ASSERT_FALSE(bitmap_files.empty());
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> btree_files,
                         CommitBTreeIndexes({"content"}, Range(2, 3)));
    ASSERT_FALSE(btree_files.empty());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> contains_an,
                         PredicateBuilder::Contains(2, "content", FieldType::STRING,
                                                    Literal(FieldType::STRING, "an", 2)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> ends_with_er,
                         PredicateBuilder::EndsWith(2, "content", FieldType::STRING,
                                                    Literal(FieldType::STRING, "er", 2)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> like_sand,
                         PredicateBuilder::Like(2, "content", FieldType::STRING,
                                                Literal(FieldType::STRING, "%and", 4)));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> out_of_range_vec,
                         VectorSearchBuilder(path_)
                             .WithFilter(ends_with_er)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(4)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*out_of_range_vec), Rows({{0, 9}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> out_of_range_ft,
                         FullTextSearchBuilder(path_)
                             .WithFilter(ends_with_er)
                             .SetQuery("content", "lake")
                             .SetLimit(4)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*out_of_range_ft), Rows({{0, 9}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> out_of_range_hybrid,
                         HybridSearchBuilder(path_)
                             .WithFilter(ends_with_er)
                             .AddVectorRoute("vec", {1}, kInnerProduct, 4)
                             .AddFullTextRoute("content", "lake", 4)
                             .WithRanker(RankerType::MRR)
                             .SetLimit(4)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*out_of_range_hybrid), Rows({{0, 2}}));

    ASSERT_OK(CommitIndexes(1, 2, {7, 6}, {7, 6}, {}));
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> id_bitmap_files,
                         CommitScalarIndexes({"id"}, "bitmap", Range(0, 3)));
    ASSERT_FALSE(id_bitmap_files.empty());
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<Predicate> mixed_and_id_0,
        PredicateBuilder::And(
            {contains_an, PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(0))}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> mixed_and_vec,
                         VectorSearchBuilder(path_)
                             .WithFilter(mixed_and_id_0)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(4)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*mixed_and_vec), Rows({{0, 9}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> mixed_and_ft,
                         FullTextSearchBuilder(path_)
                             .WithFilter(mixed_and_id_0)
                             .SetQuery("content", "lake")
                             .SetLimit(4)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*mixed_and_ft), Rows({{0, 9}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> mixed_and_hybrid,
                         HybridSearchBuilder(path_)
                             .WithFilter(mixed_and_id_0)
                             .AddVectorRoute("vec", {1}, kInnerProduct, 4)
                             .AddFullTextRoute("content", "lake", 4)
                             .WithRanker(RankerType::MRR)
                             .SetLimit(4)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*mixed_and_hybrid), Rows({{0, 2}}));

    auto id_eq_1 = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(1));
    auto id_lt_2 = PredicateBuilder::LessThan(3, "id", FieldType::INT, Literal(2));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> nested_or,
                         PredicateBuilder::Or({like_sand, id_eq_1}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> nested_or_and,
                         PredicateBuilder::And({nested_or, id_lt_2}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> nested_vec,
                         VectorSearchBuilder(path_)
                             .WithFilter(nested_or_and)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(4)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*nested_vec), Rows({{1, 8}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> nested_ft,
                         FullTextSearchBuilder(path_)
                             .WithFilter(nested_or_and)
                             .SetQuery("content", "lake")
                             .SetLimit(4)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*nested_ft), Rows({{1, 8}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> nested_hybrid,
                         HybridSearchBuilder(path_)
                             .WithFilter(nested_or_and)
                             .AddVectorRoute("vec", {1}, kInnerProduct, 4)
                             .AddFullTextRoute("content", "lake", 4)
                             .WithRanker(RankerType::MRR)
                             .SetLimit(4)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*nested_hybrid), Rows({{1, 2}}));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> mixed_nested_or,
                         PredicateBuilder::Or({contains_an, id_eq_1}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> mixed_nested_or_and,
                         PredicateBuilder::And({mixed_nested_or, id_lt_2}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> mixed_nested_vec,
                         VectorSearchBuilder(path_)
                             .WithFilter(mixed_nested_or_and)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(4)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*mixed_nested_vec), Rows({{0, 9}, {1, 8}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> mixed_nested_ft,
                         FullTextSearchBuilder(path_)
                             .WithFilter(mixed_nested_or_and)
                             .SetQuery("content", "lake")
                             .SetLimit(4)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*mixed_nested_ft), Rows({{0, 9}, {1, 8}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> mixed_nested_hybrid,
                         HybridSearchBuilder(path_)
                             .WithFilter(mixed_nested_or_and)
                             .AddVectorRoute("vec", {1}, kInnerProduct, 4)
                             .AddFullTextRoute("content", "lake", 4)
                             .WithRanker(RankerType::MRR)
                             .SetLimit(4)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*mixed_nested_hybrid), Rows({{0, 2}, {1, 1}}));

    const std::vector<std::pair<std::shared_ptr<Predicate>, Rows>> cases = {
        {contains_an, {{0, 9}, {2, 7}}},
        {ends_with_er, {{0, 9}}},
        {like_sand, {{2, 7}}},
    };
    for (const auto& [predicate, expected] : cases) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> unrefined_mixed,
                             VectorSearchBuilder(path_)
                                 .WithFilter(predicate)
                                 .SetQuery("vec", {1}, kInnerProduct)
                                 .SetLimit(4)
                                 .ExecuteLocal());
        ASSERT_TRUE(ToRows(*unrefined_mixed).empty());
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<ScoredGlobalIndexResult> refined_mixed,
            VectorSearchBuilder(path_)
                .SetOptions({{Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, "true"}})
                .WithFilter(predicate)
                .SetQuery("vec", {1}, kInnerProduct)
                .SetLimit(4)
                .ExecuteLocal());
        ASSERT_EQ(ToRows(*refined_mixed), expected);
    }

    ASSERT_OK(CommitDeletionVector(shard2_msgs[0], {0, 1}));
    const std::map<std::string, std::string> dv_opts = {
        {Options::DELETION_VECTORS_ENABLED, "true"}};
    for (const auto& predicate : {contains_an, ends_with_er}) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> deleted_btree_vec,
                             VectorSearchBuilder(path_)
                                 .SetOptions(dv_opts)
                                 .WithFilter(predicate)
                                 .SetQuery("vec", {1}, kInnerProduct)
                                 .SetLimit(4)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*deleted_btree_vec), Rows({{0, 9}}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> deleted_btree_ft,
                             FullTextSearchBuilder(path_)
                                 .SetOptions(dv_opts)
                                 .WithFilter(predicate)
                                 .SetQuery("content", "lake")
                                 .SetLimit(4)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*deleted_btree_ft), Rows({{0, 9}}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> deleted_btree_hybrid,
                             HybridSearchBuilder(path_)
                                 .SetOptions(dv_opts)
                                 .WithFilter(predicate)
                                 .AddVectorRoute("vec", {1}, kInnerProduct, 4)
                                 .AddFullTextRoute("content", "lake", 4)
                                 .WithRanker(RankerType::MRR)
                                 .SetLimit(4)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*deleted_btree_hybrid), Rows({{0, 2}}));
    }
}

TEST_F(HybridSearchBuilderTest, BTreePrefixLikeMatchesStartsWithWithoutRefinement) {
    ASSERT_OK(WriteRows(1, R"([[1,[9],"apple",0],[1,[8],"apricot",1],[1,[7],"banana",2]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9, 8, 7}, {9, 8, 7}, {}));
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> btree_files,
                         CommitBTreeIndexes({"content"}, Range(0, 2)));
    ASSERT_FALSE(btree_files.empty());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> starts_with_app,
                         PredicateBuilder::StartsWith(2, "content", FieldType::STRING,
                                                      Literal(FieldType::STRING, "app", 3)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> like_app_pct,
                         PredicateBuilder::Like(2, "content", FieldType::STRING,
                                                Literal(FieldType::STRING, "app%", 4)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> like_exact,
                         PredicateBuilder::Like(2, "content", FieldType::STRING,
                                                Literal(FieldType::STRING, "apricot", 7)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> like_suffix,
                         PredicateBuilder::Like(2, "content", FieldType::STRING,
                                                Literal(FieldType::STRING, "%ple", 4)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> like_contains,
                         PredicateBuilder::Like(2, "content", FieldType::STRING,
                                                Literal(FieldType::STRING, "%ppl%", 5)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> like_inexact,
                         PredicateBuilder::Like(2, "content", FieldType::STRING,
                                                Literal(FieldType::STRING, "ap_le", 5)));

    for (const auto& predicate : {starts_with_app, like_app_pct}) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> vec,
                             VectorSearchBuilder(path_)
                                 .WithFilter(predicate)
                                 .SetQuery("vec", {1}, kInnerProduct)
                                 .SetLimit(3)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*vec), Rows({{0, 9}}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> ft,
                             FullTextSearchBuilder(path_)
                                 .WithFilter(predicate)
                                 .SetQuery("content", "lake")
                                 .SetLimit(3)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*ft), Rows({{0, 9}}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hybrid,
                             HybridSearchBuilder(path_)
                                 .WithFilter(predicate)
                                 .AddVectorRoute("vec", {1}, kInnerProduct, 3)
                                 .AddFullTextRoute("content", "lake", 3)
                                 .WithRanker(RankerType::MRR)
                                 .SetLimit(3)
                                 .ExecuteLocal());
        ASSERT_EQ(ToRows(*hybrid), Rows({{0, 2}}));
    }

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> exact_vec,
                         VectorSearchBuilder(path_)
                             .WithFilter(like_exact)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(3)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*exact_vec), Rows({{1, 8}}));

    for (const auto& predicate : {like_suffix, like_contains, like_inexact}) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> inexact_unrefined,
                             VectorSearchBuilder(path_)
                                 .WithFilter(predicate)
                                 .SetQuery("vec", {1}, kInnerProduct)
                                 .SetLimit(3)
                                 .ExecuteLocal());
        ASSERT_TRUE(ToRows(*inexact_unrefined).empty());

        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<ScoredGlobalIndexResult> inexact_refined,
            VectorSearchBuilder(path_)
                .SetOptions({{Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, "true"}})
                .WithFilter(predicate)
                .SetQuery("vec", {1}, kInnerProduct)
                .SetLimit(3)
                .ExecuteLocal());
        ASSERT_EQ(ToRows(*inexact_refined), Rows({{0, 9}}));
    }
}

TEST_F(HybridSearchBuilderTest, SkipsIncompatibleScalarIndexAfterColumnTypeEvolution) {
    ASSERT_OK(WriteRows(1, R"([[1,[9],"lake",10],[1,[5],"lake",20]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9, 5}, {9, 5}, {}));
    auto fs = dir_->GetFileSystem();
    ScanContextBuilder scan_builder(path_);
    scan_builder.WithFileSystem(fs);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> scan_ctx, scan_builder.Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> table_scan,
                         TableScan::Create(std::move(scan_ctx)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> data_plan, table_scan->CreatePlan());
    ASSERT_EQ(data_plan->Splits().size(), 1u);
    auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(data_plan->Splits()[0]);
    ASSERT_TRUE(data_split);
    auto indexed_split =
        std::make_shared<IndexedSplitImpl>(data_split, std::vector<Range>({Range(0, 1)}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<CommitMessage> raw_idx_msg,
                         GlobalIndexWriteTask::WriteIndex(path_, "id", "bitmap", indexed_split, {},
                                                          std::nullopt, GetDefaultPool(), fs));
    auto raw_impl = std::dynamic_pointer_cast<CommitMessageImpl>(raw_idx_msg);
    ASSERT_TRUE(raw_impl);
    const auto& raw_files = raw_impl->GetNewFilesIncrement().NewIndexFiles();
    ASSERT_EQ(raw_files.size(), 1u);
    const GlobalIndexMeta& raw_meta = raw_files[0]->GetGlobalIndexMeta().value();
    ASSERT_TRUE(raw_meta.source_meta);
    ASSERT_OK_AND_ASSIGN(DataEvolutionIndexSourceMeta written_source_meta,
                         DataEvolutionIndexSourceMeta::FromIndexFile(*raw_files[0]));
    ASSERT_EQ(written_source_meta.ScanSnapshotId(), data_split->SnapshotId());
    ASSERT_EQ(written_source_meta.SourceSchemaId(), 0);
    ASSERT_OK(CommitIndexes(1, 0, {}, {}, {}, {raw_files[0]}));
    auto row0_split =
        std::make_shared<IndexedSplitImpl>(data_split, std::vector<Range>({Range(0, 0)}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<CommitMessage> row0_int_msg,
                         GlobalIndexWriteTask::WriteIndex(path_, "id", "bitmap", row0_split, {},
                                                          std::nullopt, GetDefaultPool(), fs));
    auto row0_int_impl = std::dynamic_pointer_cast<CommitMessageImpl>(row0_int_msg);
    ASSERT_TRUE(row0_int_impl);
    const auto& row0_int_files = row0_int_impl->GetNewFilesIncrement().NewIndexFiles();
    ASSERT_EQ(row0_int_files.size(), 1u);

    SchemaManager schemas(fs, path_);
    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<TableSchema>> schema0, schemas.Latest());
    ASSERT_TRUE(schema0);
    std::vector<std::shared_ptr<arrow::Field>> widened_arrow_fields =
        (*schema0)->LogicalArrowSchema()->fields();
    widened_arrow_fields[3] = arrow::field("id", arrow::int64());
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TableSchema> widened_schema,
        TableSchema::Create((*schema0)->Id() + 1, arrow::schema(widened_arrow_fields),
                            (*schema0)->PartitionKeys(), {}, (*schema0)->Options()));
    ASSERT_OK_AND_ASSIGN(std::string widened_json, widened_schema->ToJsonString());
    ASSERT_OK(fs->AtomicStore(PathUtil::JoinPath(schemas.SchemaDirectory(),
                                                 fmt::format("schema-{}", widened_schema->Id())),
                              widened_json));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<GlobalIndexScan> global_scan,
                         GlobalIndexScan::Create(path_, std::nullopt, std::shared_ptr<Predicate>(),
                                                 {}, fs, nullptr, GetDefaultPool()));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<GlobalIndexReader>> id_readers,
                         global_scan->CreateReaders("id", std::nullopt));
    ASSERT_TRUE(id_readers.empty());

    auto id_eq_10 = PredicateBuilder::Equal(3, "id", FieldType::BIGINT, Literal(int64_t{10}));
    auto batch_scan_plan =
        [&](const std::shared_ptr<Predicate>& pred,
            const std::map<std::string, std::string>& extra_opts) -> Result<std::shared_ptr<Plan>> {
        ScanContextBuilder batch_ctx_builder(path_);
        batch_ctx_builder.WithFileSystem(fs).SetPredicate(pred).SetOptions(extra_opts);
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ScanContext> batch_ctx, batch_ctx_builder.Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableScan> batch_scan,
                               TableScan::Create(std::move(batch_ctx)));
        return batch_scan->CreatePlan();
    };
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> all_incompat_plan, batch_scan_plan(id_eq_10, {}));
    ASSERT_EQ(all_incompat_plan->Splits().size(), 1u);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<CommitMessage> content_idx_msg,
                         GlobalIndexWriteTask::WriteIndex(path_, "content", "bitmap", indexed_split,
                                                          {}, std::nullopt, GetDefaultPool(), fs));
    auto content_impl = std::dynamic_pointer_cast<CommitMessageImpl>(content_idx_msg);
    ASSERT_TRUE(content_impl);
    const auto& content_files = content_impl->GetNewFilesIncrement().NewIndexFiles();
    ASSERT_EQ(content_files.size(), 1u);
    ASSERT_OK(CommitIndexes(1, 0, {}, {}, {}, {content_files[0]}));
    auto content_eq_sand = PredicateBuilder::Equal(2, "content", FieldType::STRING,
                                                   Literal(FieldType::STRING, "sand", 4));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> unrelated_plan,
                         batch_scan_plan(content_eq_sand, {}));
    ASSERT_EQ(unrelated_plan->Splits().size(), 0u);

    auto commit_index_change = [&](std::vector<std::shared_ptr<IndexFileMeta>> added,
                                   std::vector<std::shared_ptr<IndexFileMeta>> deleted) -> Status {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<CommitContext> ctx,
                               CommitContextBuilder(path_, "hybrid-test").Finish());
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileStoreCommit> commit,
                               FileStoreCommit::Create(std::move(ctx)));
        auto msg = std::make_shared<CommitMessageImpl>(
            BinaryRowGenerator::GenerateRow({1}, GetDefaultPool().get()), 0, std::nullopt,
            DataIncrement({}, {}, {}, std::move(added), std::move(deleted)),
            CompactIncrement({}, {}, {}));
        return commit->Commit({msg});
    };

    auto row1_split =
        std::make_shared<IndexedSplitImpl>(data_split, std::vector<Range>({Range(1, 1)}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<CommitMessage> row1_bigint_msg,
                         GlobalIndexWriteTask::WriteIndex(path_, "id", "bitmap", row1_split, {},
                                                          std::nullopt, GetDefaultPool(), fs));
    auto row1_impl = std::dynamic_pointer_cast<CommitMessageImpl>(row1_bigint_msg);
    ASSERT_TRUE(row1_impl);
    const auto& row1_files = row1_impl->GetNewFilesIncrement().NewIndexFiles();
    ASSERT_EQ(row1_files.size(), 1u);
    ASSERT_OK(commit_index_change({row0_int_files[0], row1_files[0]}, {raw_files[0]}));
    for (const std::map<std::string, std::string>& mode_opts :
         std::vector<std::map<std::string, std::string>>{
             {},
             {{Options::SCALAR_INDEX_SEARCH_MODE, "fast"}},
             {{Options::SCALAR_INDEX_SEARCH_MODE, "full"}},
             {{Options::SCALAR_INDEX_SEARCH_MODE, "detail"}}}) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> partial_plan,
                             batch_scan_plan(id_eq_10, mode_opts));
        ASSERT_EQ(partial_plan->Splits().size(), 1u);
    }

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<CommitMessage> row0_bigint_msg,
                         GlobalIndexWriteTask::WriteIndex(path_, "id", "bitmap", row0_split, {},
                                                          std::nullopt, GetDefaultPool(), fs));
    auto row0_impl = std::dynamic_pointer_cast<CommitMessageImpl>(row0_bigint_msg);
    ASSERT_TRUE(row0_impl);
    const auto& row0_files = row0_impl->GetNewFilesIncrement().NewIndexFiles();
    ASSERT_EQ(row0_files.size(), 1u);
    ASSERT_OK(commit_index_change({row0_files[0]}, {row0_int_files[0]}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> rebuilt_plan, batch_scan_plan(id_eq_10, {}));
    ASSERT_EQ(rebuilt_plan->Splits().size(), 1u);
    auto rebuilt_indexed = std::dynamic_pointer_cast<IndexedSplitImpl>(rebuilt_plan->Splits()[0]);
    ASSERT_TRUE(rebuilt_indexed);
    ASSERT_EQ(rebuilt_indexed->RowRanges(), std::vector<Range>({Range(0, 0)}));

    ASSERT_OK(
        commit_index_change({raw_files[0]}, {row0_files[0], row1_files[0], content_files[0]}));

    auto id_eq_20 = PredicateBuilder::Equal(3, "id", FieldType::BIGINT, Literal(int64_t{20}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hits,
                         VectorSearchBuilder(path_)
                             .WithFilter(id_eq_20)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(2)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 5}}));
    FullTextSearchBuilder ft_builder(path_);
    ft_builder.AddOption(Options::SCALAR_INDEX_PREFILTER_SEARCH_MODE, "full")
        .WithFilter(id_eq_20)
        .SetQuery("content", "lake")
        .SetLimit(2);
    ASSERT_OK_AND_ASSIGN(hits, ft_builder.ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 5}}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextScan> ft_scan, ft_builder.NewFullTextScan());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FullTextScan::Plan> ft_plan, ft_scan->CreatePlan());
    ASSERT_EQ(ft_plan->Splits().size(), 1u);
    auto ft_split = std::dynamic_pointer_cast<IndexFullTextSearchSplitImpl>(ft_plan->Splits()[0]);
    ASSERT_TRUE(ft_split);
    ASSERT_TRUE(ft_split->ScalarIndexFiles().empty());
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<FullTextSearchSplit> worker_split,
        IndexFullTextSearchSplitImpl::Create(
            ft_split->SnapshotId(), ft_split->ColumnName(), ft_split->RowRangeStart(),
            ft_split->RowRangeEnd(), ft_split->FullTextIndexFiles(), ft_split->SearchRowRanges(),
            {raw_files[0]}, ft_split->SchemaId()));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextRead> ft_read, ft_builder.NewFullTextRead());
    ASSERT_OK_AND_ASSIGN(hits, ft_read->Read({worker_split}));
    ASSERT_EQ(ToRows(*hits), Rows({{1, 5}}));

    std::vector<std::shared_ptr<arrow::Field>> renamed_arrow_fields =
        (*schema0)->LogicalArrowSchema()->fields();
    renamed_arrow_fields[3] = arrow::field("user_id", arrow::int32());
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TableSchema> renamed_schema,
        TableSchema::Create(widened_schema->Id() + 1, arrow::schema(renamed_arrow_fields),
                            (*schema0)->PartitionKeys(), {}, (*schema0)->Options()));
    ASSERT_OK_AND_ASSIGN(std::string renamed_json, renamed_schema->ToJsonString());
    ASSERT_OK(fs->AtomicStore(PathUtil::JoinPath(schemas.SchemaDirectory(),
                                                 fmt::format("schema-{}", renamed_schema->Id())),
                              renamed_json));
    ASSERT_OK_AND_ASSIGN(
        global_scan, GlobalIndexScan::Create(path_, std::nullopt, std::shared_ptr<Predicate>(), {},
                                             fs, nullptr, GetDefaultPool()));
    ASSERT_OK_AND_ASSIGN(id_readers, global_scan->CreateReaders("user_id", std::nullopt));
    ASSERT_EQ(id_readers.size(), 1u);
    auto user_id_eq_20 = PredicateBuilder::Equal(3, "user_id", FieldType::INT, Literal(20));
    ASSERT_OK_AND_ASSIGN(hits, VectorSearchBuilder(path_)
                                   .WithFilter(user_id_eq_20)
                                   .SetQuery("vec", {1}, kInnerProduct)
                                   .SetLimit(2)
                                   .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{1, 5}}));

    ASSERT_OK_AND_ASSIGN(DataEvolutionIndexSourceMeta missing_schema_meta,
                         DataEvolutionIndexSourceMeta::Create(/*scan_snapshot_id=*/2,
                                                              /*source_schema_id=*/99));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Bytes> missing_schema_bytes,
                         missing_schema_meta.Serialize(GetDefaultPool()));
    auto missing_schema_file = std::make_shared<IndexFileMeta>(
        raw_files[0]->IndexType(), raw_files[0]->FileName(), raw_files[0]->FileSize(),
        raw_files[0]->RowCount(), raw_files[0]->DvRanges(), raw_files[0]->ExternalPath(),
        GlobalIndexMeta(raw_meta.row_range_start, raw_meta.row_range_end, raw_meta.index_field_id,
                        raw_meta.extra_field_ids, raw_meta.index_meta, missing_schema_bytes));
    std::map<int64_t, std::shared_ptr<TableSchema>> schema_cache;
    ASSERT_OK_AND_ASSIGN(bool missing_compatible,
                         GlobalIndexScanImpl::IsIndexFileSchemaCompatible(
                             *missing_schema_file, *renamed_schema, &schemas, &schema_cache));
    ASSERT_FALSE(missing_compatible);

    auto bad_source_bytes =
        std::make_shared<Bytes>(std::string("DEIX\x00\x00\x00\x7f", 8), GetDefaultPool().get());
    auto bad_source_file = std::make_shared<IndexFileMeta>(
        raw_files[0]->IndexType(), raw_files[0]->FileName(), raw_files[0]->FileSize(),
        raw_files[0]->RowCount(), raw_files[0]->DvRanges(), raw_files[0]->ExternalPath(),
        GlobalIndexMeta(raw_meta.row_range_start, raw_meta.row_range_end, raw_meta.index_field_id,
                        raw_meta.extra_field_ids, raw_meta.index_meta, bad_source_bytes));
    ASSERT_OK_AND_ASSIGN(bool bad_source_compatible,
                         GlobalIndexScanImpl::IsIndexFileSchemaCompatible(
                             *bad_source_file, *renamed_schema, &schemas, &schema_cache));
    ASSERT_FALSE(bad_source_compatible);

    ASSERT_OK(WriteRows(1, R"([[1,[12],"lake",30]])"));
    auto primary_vec_with_missing_schema = std::make_shared<IndexFileMeta>(
        "hybrid-vector-test", "shard-1-missing-schema.index", 1, 1, std::nullopt, std::nullopt,
        GlobalIndexMeta(2, 2, 1, std::nullopt,
                        std::make_shared<Bytes>(std::string(1, 12), GetDefaultPool().get()),
                        missing_schema_bytes));
    auto primary_ft_with_missing_schema = std::make_shared<IndexFileMeta>(
        "hybrid-text-test", "shard-2-missing-schema.index", 1, 1, std::nullopt, std::nullopt,
        GlobalIndexMeta(2, 2, 2, std::nullopt,
                        std::make_shared<Bytes>(std::string(1, 12), GetDefaultPool().get()),
                        missing_schema_bytes));
    ASSERT_OK(CommitIndexes(1, 2, {}, {}, {},
                            {primary_vec_with_missing_schema, primary_ft_with_missing_schema}));
    ASSERT_OK_AND_ASSIGN(
        hits,
        VectorSearchBuilder(path_).SetQuery("vec", {1}, kInnerProduct).SetLimit(1).ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{2, 12}}));
    ASSERT_OK_AND_ASSIGN(
        hits, FullTextSearchBuilder(path_).SetQuery("content", "lake").SetLimit(1).ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{2, 12}}));
    ASSERT_OK_AND_ASSIGN(hits, HybridSearchBuilder(path_)
                                   .AddVectorRoute("vec", {1}, kInnerProduct, 1)
                                   .AddFullTextRoute("content", "lake", 1)
                                   .WithRanker(RankerType::MRR)
                                   .SetLimit(1)
                                   .ExecuteLocal());
    ASSERT_EQ(ToRows(*hits), Rows({{2, 2}}));
}

TEST_F(HybridSearchBuilderTest, WritesAndReadsScalarIndexOnNonMainBranchWithDivergentSchema) {
    auto fs = dir_->GetFileSystem();
    SchemaManager main_schemas(fs, path_);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> main_schema0, main_schemas.ReadSchema(0));
    ASSERT_OK_AND_ASSIGN(std::string schema0_json, main_schema0->ToJsonString());
    SchemaManager dev_schemas(fs, path_, "dev");
    ASSERT_OK(fs->Mkdirs(dev_schemas.SchemaDirectory()));
    ASSERT_OK(fs->AtomicStore(PathUtil::JoinPath(dev_schemas.SchemaDirectory(), "schema-0"),
                              schema0_json));

    std::vector<std::shared_ptr<arrow::Field>> main_widened =
        main_schema0->LogicalArrowSchema()->fields();
    main_widened[3] = arrow::field("id", arrow::int64());
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TableSchema> main_schema1,
        TableSchema::Create(1, arrow::schema(main_widened), main_schema0->PartitionKeys(), {},
                            main_schema0->Options()));
    ASSERT_OK_AND_ASSIGN(std::string main_schema1_json, main_schema1->ToJsonString());
    ASSERT_OK(fs->AtomicStore(PathUtil::JoinPath(main_schemas.SchemaDirectory(), "schema-1"),
                              main_schema1_json));

    ASSERT_OK(WriteRows(1, R"([[1,[9],"lake",10],[1,[5],"lake",20]])", "dev"));
    ASSERT_OK(CommitIndexes(1, 0, {9, 5}, {9, 5}, {}, {}, "dev"));

    const std::map<std::string, std::string> dev_opts = {{Options::BRANCH, "dev"}};
    ScanContextBuilder scan_builder(path_);
    scan_builder.WithFileSystem(fs).SetOptions(dev_opts);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> scan_ctx, scan_builder.Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> table_scan,
                         TableScan::Create(std::move(scan_ctx)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> data_plan, table_scan->CreatePlan());
    ASSERT_EQ(data_plan->Splits().size(), 1u);
    auto data_split = std::dynamic_pointer_cast<DataSplitImpl>(data_plan->Splits()[0]);
    ASSERT_TRUE(data_split);
    auto indexed_split =
        std::make_shared<IndexedSplitImpl>(data_split, std::vector<Range>({Range(0, 1)}));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<CommitMessage> dev_idx_msg,
        GlobalIndexWriteTask::WriteIndex(path_, "id", "bitmap", indexed_split, dev_opts,
                                         std::nullopt, GetDefaultPool(), fs));
    auto dev_impl = std::dynamic_pointer_cast<CommitMessageImpl>(dev_idx_msg);
    ASSERT_TRUE(dev_impl);
    const auto& dev_files = dev_impl->GetNewFilesIncrement().NewIndexFiles();
    ASSERT_EQ(dev_files.size(), 1u);
    ASSERT_OK_AND_ASSIGN(DataEvolutionIndexSourceMeta dev_source_meta,
                         DataEvolutionIndexSourceMeta::FromIndexFile(*dev_files[0]));
    ASSERT_EQ(dev_source_meta.SourceSchemaId(), 0);
    ASSERT_OK(CommitIndexes(1, 0, {}, {}, {}, {dev_files[0]}, "dev"));

    auto id_eq_10 = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(10));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> vec_hits,
                         VectorSearchBuilder(path_)
                             .SetOptions(dev_opts)
                             .WithFilter(id_eq_10)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(2)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*vec_hits), Rows({{0, 9}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> ft_hits,
                         FullTextSearchBuilder(path_)
                             .SetOptions(dev_opts)
                             .WithFilter(id_eq_10)
                             .SetQuery("content", "lake")
                             .SetLimit(2)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*ft_hits), Rows({{0, 9}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hybrid_hits,
                         HybridSearchBuilder(path_)
                             .SetOptions(dev_opts)
                             .WithFilter(id_eq_10)
                             .AddVectorRoute("vec", {1}, kInnerProduct, 2)
                             .AddFullTextRoute("content", "lake", 2)
                             .WithRanker(RankerType::MRR)
                             .SetLimit(2)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*hybrid_hits), Rows({{0, 2}}));
}

TEST_F(HybridSearchBuilderTest, NestedPartialEvaluationExactness) {
    ASSERT_OK(WriteRows(1, R"([[1,[9],"banner",0],[1,[8],"sand",1]])"));
    ASSERT_OK(CommitIndexes(1, 0, {9, 8}, {9, 8}, {}));
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> id_bitmap_files,
                         CommitScalarIndexes({"id"}, "bitmap", Range(0, 1)));
    ASSERT_FALSE(id_bitmap_files.empty());

    auto id_eq_0 = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(0));
    auto id_eq_1 = PredicateBuilder::Equal(3, "id", FieldType::INT, Literal(1));
    auto id_lt_1 = PredicateBuilder::LessThan(3, "id", FieldType::INT, Literal(1));
    auto id_lt_2 = PredicateBuilder::LessThan(3, "id", FieldType::INT, Literal(2));
    auto content_eq_sand = PredicateBuilder::Equal(2, "content", FieldType::STRING,
                                                   Literal(FieldType::STRING, "sand", 4));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> partial_branch,
                         PredicateBuilder::And({id_eq_1, content_eq_sand}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> nested_or,
                         PredicateBuilder::Or({id_eq_0, partial_branch}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> pruned_and,
                         PredicateBuilder::And({nested_or, id_lt_1}));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> vec_hits,
                         VectorSearchBuilder(path_)
                             .WithFilter(pruned_and)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(2)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*vec_hits), Rows({{0, 9}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> ft_hits,
                         FullTextSearchBuilder(path_)
                             .WithFilter(pruned_and)
                             .SetQuery("content", "lake")
                             .SetLimit(2)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*ft_hits), Rows({{0, 9}}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> hybrid_hits,
                         HybridSearchBuilder(path_)
                             .WithFilter(pruned_and)
                             .AddVectorRoute("vec", {1}, kInnerProduct, 2)
                             .AddFullTextRoute("content", "lake", 2)
                             .WithRanker(RankerType::MRR)
                             .SetLimit(2)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*hybrid_hits), Rows({{0, 2}}));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> unpruned_and,
                         PredicateBuilder::And({nested_or, id_lt_2}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> unrefined_hits,
                         VectorSearchBuilder(path_)
                             .WithFilter(unpruned_and)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(2)
                             .ExecuteLocal());
    ASSERT_TRUE(ToRows(*unrefined_hits).empty());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> refined_hits,
                         VectorSearchBuilder(path_)
                             .SetOptions({{Options::GLOBAL_INDEX_FILTER_REFINE_FROM_DATA, "true"}})
                             .WithFilter(unpruned_and)
                             .SetQuery("vec", {1}, kInnerProduct)
                             .SetLimit(2)
                             .ExecuteLocal());
    ASSERT_EQ(ToRows(*refined_hits), Rows({{0, 9}, {1, 8}}));
}
}  // namespace
}  // namespace paimon::test
