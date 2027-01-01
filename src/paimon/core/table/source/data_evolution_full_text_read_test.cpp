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

#include "paimon/core/table/source/data_evolution_full_text_read.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "fmt/format.h"
#include "gtest/gtest.h"
#include "paimon/catalog/catalog.h"
#include "paimon/catalog/identifier.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/core/index/global_index_meta.h"
#include "paimon/core/index/index_file_meta.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/source/index_full_text_search_split_impl.h"
#include "paimon/core/table/source/raw_full_text_read_impl.h"
#include "paimon/core/table/source/raw_full_text_search_split_impl.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/core/utils/tag_manager.h"
#include "paimon/defs.h"
#include "paimon/executor.h"
#include "paimon/factories/factory.h"
#include "paimon/fs/file_system.h"
#include "paimon/global_index/bitmap_scored_global_index_result.h"
#include "paimon/global_index/global_indexer.h"
#include "paimon/global_index/global_indexer_factory.h"
#include "paimon/predicate/full_text_match.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/table/source/full_text_search_builder.h"
#include "paimon/testing/mock/mock_global_index_reader.h"
#include "paimon/testing/utils/snapshot_test_helper.h"
#include "paimon/testing/utils/test_helper.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/utils/range.h"

namespace paimon::test {
namespace {
constexpr char kFakeIndexType[] = "fake-full-text";
constexpr char kFakeScalarIndexType[] = "fake-scalar";
constexpr char kOtherFakeScalarIndexType[] = "other-fake-scalar";
constexpr char kQuery[] = R"({"match":{"query":"paimon"}})";

class RejectingSearchExecutor : public Executor {
 public:
    explicit RejectingSearchExecutor(uint32_t rejected_submission)
        : rejected_submission_(rejected_submission) {}

    void Add(std::function<void()> task) override {
        std::lock_guard<std::mutex> lock(mutex_);
        if (++submissions_ == rejected_submission_) {
            rejected_.set_value();
            throw std::bad_alloc();
        }
        tasks_.push_back(std::move(task));
    }

    void ShutdownNow() override {
        std::lock_guard<std::mutex> lock(mutex_);
        tasks_.clear();
    }

    uint32_t GetThreadNum() const override {
        return 2;
    }

    bool WaitUntilRejected() {
        return rejected_.get_future().wait_for(std::chrono::seconds(5)) ==
               std::future_status::ready;
    }

    void RunAcceptedTasks() {
        std::vector<std::function<void()>> tasks;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            tasks.swap(tasks_);
        }
        for (const auto& task : tasks) {
            task();
        }
    }

 private:
    uint32_t rejected_submission_;
    uint32_t submissions_ = 0;
    std::mutex mutex_;
    std::promise<void> rejected_;
    std::vector<std::function<void()>> tasks_;
};

struct RecordedSearch {
    std::string file_name;
    std::vector<std::string> schema_fields;
    std::string field_name;
    std::string query;
    int32_t limit;
    std::optional<std::vector<int64_t>> include_row_ids;
};

class FakeIndexState {
 public:
    static FakeIndexState& Instance() {
        static FakeIndexState state;
        return state;
    }

    void Reset() {
        std::lock_guard<std::mutex> lock(mutex_);
        scores_.clear();
        searches_.clear();
        scalar_rows_.clear();
    }

    void SetScores(const std::string& file_name, std::vector<float> scores) {
        std::lock_guard<std::mutex> lock(mutex_);
        scores_[file_name] = std::move(scores);
    }

    Result<std::vector<float>> Scores(const std::string& file_name) const {
        std::lock_guard<std::mutex> lock(mutex_);
        auto iter = scores_.find(file_name);
        if (iter == scores_.end()) {
            return Status::Invalid("no scores for fake index file " + file_name);
        }
        return iter->second;
    }

    void SetScalarRows(const std::string& file_name, const std::vector<int64_t>& rows) {
        std::lock_guard<std::mutex> lock(mutex_);
        scalar_rows_[file_name] = rows;
    }

    std::optional<std::vector<int64_t>> ScalarRows(const std::string& file_name) const {
        std::lock_guard<std::mutex> lock(mutex_);
        auto iter = scalar_rows_.find(file_name);
        if (iter == scalar_rows_.end()) {
            return std::nullopt;
        }
        return iter->second;
    }

    void Record(RecordedSearch search) {
        std::lock_guard<std::mutex> lock(mutex_);
        searches_[search.file_name] = std::move(search);
    }

    std::map<std::string, RecordedSearch> Searches() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return searches_;
    }

 private:
    mutable std::mutex mutex_;
    std::map<std::string, std::vector<float>> scores_;
    std::map<std::string, RecordedSearch> searches_;
    std::map<std::string, std::vector<int64_t>> scalar_rows_;
};

class FakeFullTextReader : public MockGlobalIndexReader {
 public:
    FakeFullTextReader(const std::string& file_name, std::vector<std::string> schema_fields,
                       std::vector<float> scores)
        : file_name_(file_name),
          schema_fields_(std::move(schema_fields)),
          scores_(std::move(scores)) {}

    Result<std::shared_ptr<ScoredGlobalIndexResult>> VisitFullTextSearch(
        const std::shared_ptr<FullTextSearch>& search) override {
        RecordedSearch recorded{file_name_,    schema_fields_, search->field_name,
                                search->query, search->limit,  std::nullopt};
        if (search->include_row_ids) {
            std::vector<int64_t> row_ids;
            for (auto iter = search->include_row_ids->Begin();
                 iter != search->include_row_ids->End(); ++iter) {
                row_ids.push_back(*iter);
            }
            recorded.include_row_ids = std::move(row_ids);
        }
        FakeIndexState::Instance().Record(std::move(recorded));

        std::vector<std::pair<int64_t, float>> rows;
        for (int64_t row = 0; row < static_cast<int64_t>(scores_.size()); ++row) {
            if (!search->include_row_ids || search->include_row_ids->Contains(row)) {
                rows.emplace_back(row, scores_[row]);
            }
        }
        std::sort(rows.begin(), rows.end(), [](const auto& left, const auto& right) {
            return left.second != right.second ? left.second > right.second
                                               : left.first < right.first;
        });
        rows.resize(std::min(rows.size(), static_cast<size_t>(search->limit)));
        std::sort(rows.begin(), rows.end());
        RoaringBitmap64 bitmap;
        std::vector<float> scores;
        for (const auto& [row, score] : rows) {
            bitmap.Add(row);
            scores.push_back(score);
        }
        return std::make_shared<BitmapScoredGlobalIndexResult>(std::move(bitmap),
                                                               std::move(scores));
    }

 private:
    std::string file_name_;
    std::vector<std::string> schema_fields_;
    std::vector<float> scores_;
};

class FakeFullTextIndexer : public GlobalIndexer {
 public:
    Result<std::optional<std::vector<std::string>>> GetExtraFieldNames() const override {
        return std::optional<std::vector<std::string>>();
    }

    Result<std::shared_ptr<GlobalIndexWriter>> CreateWriter(
        const std::string& field_name, ::ArrowSchema* arrow_schema,
        const std::shared_ptr<GlobalIndexFileWriter>& file_writer,
        const std::shared_ptr<MemoryPool>& pool) const override {
        return Status::NotImplemented("fake full-text index cannot be written");
    }

    Result<std::shared_ptr<GlobalIndexReader>> CreateReader(
        ::ArrowSchema* arrow_schema, const std::shared_ptr<GlobalIndexFileReader>& file_reader,
        const std::vector<GlobalIndexIOMeta>& files, int64_t total_row_count,
        const std::optional<std::vector<Range>>& row_ranges,
        const std::shared_ptr<MemoryPool>& pool) const override {
        PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> schema,
                                          arrow::ImportSchema(arrow_schema));
        if (files.size() != 1) {
            return Status::Invalid("fake full-text index expects one file per shard");
        }
        std::string file_name = PathUtil::GetName(files[0].file_path);
        PAIMON_ASSIGN_OR_RAISE(std::vector<float> scores,
                               FakeIndexState::Instance().Scores(file_name));
        if (static_cast<int64_t>(scores.size()) != total_row_count) {
            return Status::Invalid("fake full-text index expects a score for each row");
        }
        return std::make_shared<FakeFullTextReader>(file_name, schema->field_names(),
                                                    std::move(scores));
    }

    bool SupportsFullTextSearch() const override {
        return true;
    }
};

class FakeFullTextIndexerFactory : public GlobalIndexerFactory {
 public:
    const char* Identifier() const override {
        return "fake-full-text-global";
    }

    Result<std::unique_ptr<GlobalIndexer>> Create(
        const std::map<std::string, std::string>& options) const override {
        return std::make_unique<FakeFullTextIndexer>();
    }
};
REGISTER_PAIMON_FACTORY(FakeFullTextIndexerFactory);

class FakeScalarReader : public MockGlobalIndexReader {
 public:
    FakeScalarReader() : MockGlobalIndexReader(/*supports_search=*/false) {}

    Result<std::shared_ptr<GlobalIndexResult>> VisitEndsWith(const Literal& suffix) override {
        return MakeResult(/*is_exact=*/false);
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitContains(const Literal& literal) override {
        return MakeResult(/*is_exact=*/false);
    }

    Result<std::shared_ptr<GlobalIndexResult>> VisitLike(const Literal& literal) override {
        return MakeResult(/*is_exact=*/false);
    }
};

class FakeScalarIndexer : public GlobalIndexer {
 public:
    Result<std::optional<std::vector<std::string>>> GetExtraFieldNames() const override {
        return std::optional<std::vector<std::string>>();
    }

    Result<std::shared_ptr<GlobalIndexWriter>> CreateWriter(
        const std::string& field_name, ::ArrowSchema* arrow_schema,
        const std::shared_ptr<GlobalIndexFileWriter>& file_writer,
        const std::shared_ptr<MemoryPool>& pool) const override {
        return Status::NotImplemented("fake scalar index cannot be written");
    }

    Result<std::shared_ptr<GlobalIndexReader>> CreateReader(
        ::ArrowSchema* arrow_schema, const std::shared_ptr<GlobalIndexFileReader>& file_reader,
        const std::vector<GlobalIndexIOMeta>& files, int64_t total_row_count,
        const std::optional<std::vector<Range>>& row_ranges,
        const std::shared_ptr<MemoryPool>& pool) const override {
        if (files.size() != 1) {
            return Status::Invalid("fake scalar index expects one file per shard");
        }
        auto reader = std::make_shared<FakeScalarReader>();
        std::optional<std::vector<int64_t>> rows =
            FakeIndexState::Instance().ScalarRows(PathUtil::GetName(files[0].file_path));
        if (rows) {
            reader->SetDefaultResult(rows.value());
        } else {
            reader->SetReturnNullptr();
        }
        return std::shared_ptr<GlobalIndexReader>(std::move(reader));
    }
};

class FakeScalarIndexerFactory : public GlobalIndexerFactory {
 public:
    const char* Identifier() const override {
        return "fake-scalar-global";
    }

    Result<std::unique_ptr<GlobalIndexer>> Create(
        const std::map<std::string, std::string>& options) const override {
        return std::make_unique<FakeScalarIndexer>();
    }
};
REGISTER_PAIMON_FACTORY(FakeScalarIndexerFactory);

class OtherFakeScalarIndexerFactory : public FakeScalarIndexerFactory {
 public:
    const char* Identifier() const override {
        return "other-fake-scalar-global";
    }
};
REGISTER_PAIMON_FACTORY(OtherFakeScalarIndexerFactory);

using ScoredRows = std::vector<std::pair<int64_t, float>>;

ScoredRows ToRows(const ScoredGlobalIndexResult& result) {
    ScoredRows rows;
    auto iter = result.CreateScoredIterator().value();
    while (iter->HasNext()) {
        rows.push_back(iter->NextWithScore());
    }
    return rows;
}
}  // namespace

TEST(InMemoryGlobalIndexFilesTest, TestTemporaryFileLifetimeAndIsolation) {
    const std::string contents("a\0b", 3);
    std::shared_ptr<MemoryPool> pool = GetMemoryPool();
    std::unique_ptr<InputStream> input;
    {
        InMemoryGlobalIndexFiles files(pool);
        ASSERT_OK_AND_ASSIGN(std::string path, files.NewPath("full-text"));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<OutputStream> output, files.NewOutputStream(path));
        ASSERT_NOK(output->Write(contents.data(), -1));
        ASSERT_NOK(output->Write(nullptr, 1));
        ASSERT_OK_AND_ASSIGN(int64_t written, output->Write(contents.data(), contents.size()));
        ASSERT_EQ(written, 3);
        ASSERT_NOK(files.GetInputStream(path));
        ASSERT_OK(output->Close());
        ASSERT_OK(output->Close());
        ASSERT_NOK(output->Write(contents.data(), contents.size()));
        ASSERT_OK_AND_ASSIGN(int64_t position, output->GetPos());
        ASSERT_EQ(position, written);
        ASSERT_OK_AND_ASSIGN(int64_t size, files.GetFileSize(path));
        ASSERT_EQ(size, written);
        ASSERT_OK_AND_ASSIGN(input, files.GetInputStream(path));

        InMemoryGlobalIndexFiles other_search(pool);
        ASSERT_OK_AND_ASSIGN(std::string other_path, other_search.NewPath("full-text"));
        ASSERT_NE(path, other_path);
        ASSERT_NOK(other_search.GetInputStream(path));
        ASSERT_OK_AND_ASSIGN(output, other_search.NewOutputStream(other_path));
        ASSERT_OK_AND_ASSIGN(written, output->Write(nullptr, 0));
        ASSERT_EQ(written, 0);
        ASSERT_OK(output->Close());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<InputStream> empty_file,
                             other_search.GetInputStream(other_path));
        ASSERT_OK_AND_ASSIGN(size, empty_file->Length());
        ASSERT_EQ(size, 0);
    }
    ASSERT_GT(pool->CurrentUsage(), 0u);
    std::string bytes(contents.size(), '\0');
    ASSERT_OK_AND_ASSIGN(int64_t read, input->Read(bytes.data(), bytes.size(), 0));
    ASSERT_EQ(read, 3);
    ASSERT_EQ(bytes, contents);
    input.reset();
    ASSERT_EQ(pool->CurrentUsage(), 0u);
}

class DataEvolutionFullTextReadTest : public ::testing::Test {
 protected:
    void SetUp() override {
        FakeIndexState::Instance().Reset();
        dir_ = UniqueTestDirectory::Create("local");
        ASSERT_TRUE(dir_);
        auto schema = arrow::schema({arrow::field("id", arrow::int32()),
                                     arrow::field("content", arrow::utf8()),
                                     arrow::field("title", arrow::utf8())});
        ::ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> catalog, Catalog::Create(dir_->Str(), {}));
        ASSERT_OK(catalog->CreateDatabase("foo", {}, /*ignore_if_exists=*/false));
        ASSERT_OK(catalog->CreateTable(Identifier("foo", "bar"), &c_schema,
                                       /*partition_keys=*/{}, /*primary_keys=*/{},
                                       {{Options::FILE_FORMAT, "parquet"},
                                        {Options::FILE_SYSTEM, "local"},
                                        {Options::ROW_TRACKING_ENABLED, "true"},
                                        {Options::DATA_EVOLUTION_ENABLED, "true"}},
                                       /*ignore_if_exists=*/false));
        table_path_ = PathUtil::JoinPath(dir_->Str(), "foo.db/bar");
    }

    std::shared_ptr<FullTextSearchSplit> NewSplit(
        const std::string& file_name, const Range& range, const std::vector<float>& scores,
        const std::vector<Range>& search_row_ranges, int32_t index_field_id = 1,
        const std::optional<std::vector<int32_t>>& extra_field_ids = std::nullopt,
        int64_t snapshot_id = 1, const std::string& index_type = kFakeIndexType,
        const std::vector<std::shared_ptr<IndexFileMeta>>& scalar_index_files = {}) const {
        FakeIndexState::Instance().SetScores(file_name, scores);
        GlobalIndexMeta meta(range.from, range.to, index_field_id, extra_field_ids,
                             /*index_meta=*/nullptr);
        auto file = std::make_shared<IndexFileMeta>(
            index_type, file_name, /*file_size=*/128, /*row_count=*/range.Count(),
            /*dv_ranges=*/std::nullopt, /*external_path=*/std::nullopt, meta);
        return IndexFullTextSearchSplitImpl::Create(snapshot_id, "content", range.from, range.to,
                                                    {file}, search_row_ranges, scalar_index_files,
                                                    TableSchema::FIRST_SCHEMA_ID)
            .value();
    }

    std::shared_ptr<FullTextSearchSplit> NewFilteredSplit(
        const std::string& file_name, const Range& range, const std::vector<float>& scores,
        const std::vector<std::shared_ptr<IndexFileMeta>>& scalar_index_files) const {
        return NewSplit(file_name, range, scores, {range}, /*index_field_id=*/1,
                        /*extra_field_ids=*/std::nullopt, /*snapshot_id=*/1, kFakeIndexType,
                        scalar_index_files);
    }

    static std::shared_ptr<IndexFileMeta> NewScalarFile(
        const std::string& file_name, const Range& range, int32_t index_field_id,
        const std::string& index_type = kFakeScalarIndexType,
        const std::optional<std::vector<int32_t>>& extra_field_ids = std::nullopt) {
        GlobalIndexMeta meta(range.from, range.to, index_field_id, extra_field_ids,
                             /*index_meta=*/nullptr);
        return std::make_shared<IndexFileMeta>(
            index_type, file_name, /*file_size=*/128, /*row_count=*/range.Count(),
            /*dv_ranges=*/std::nullopt, /*external_path=*/std::nullopt, meta);
    }

    static std::shared_ptr<Predicate> IdEquals(int32_t id) {
        return PredicateBuilder::Equal(/*field_index=*/0, "id", FieldType::INT, Literal(id));
    }

    static std::shared_ptr<Predicate> TitleEquals(const std::string& title) {
        return PredicateBuilder::Equal(/*field_index=*/2, "title", FieldType::STRING,
                                       Literal(FieldType::STRING, title.data(), title.size()));
    }

    Result<ScoredRows> ReadWithFilter(
        const std::vector<std::shared_ptr<FullTextSearchSplit>>& splits,
        const std::shared_ptr<Predicate>& filter, int32_t limit = 10) const {
        std::unique_ptr<FullTextSearchBuilder> builder = NewBuilder(limit);
        builder->WithFilter(filter);
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FullTextRead> read, builder->NewFullTextRead());
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<ScoredGlobalIndexResult> result, read->Read(splits));
        return ToRows(*result);
    }

    std::unique_ptr<FullTextSearchBuilder> NewBuilder(int32_t limit) const {
        auto builder = std::make_unique<FullTextSearchBuilder>(table_path_);
        builder->SetQuery("content", kQuery).SetLimit(limit);
        return builder;
    }

    std::unique_ptr<UniqueTestDirectory> dir_;
    std::string table_path_;
};

TEST_F(DataEvolutionFullTextReadTest, TestMergesShardResultsIntoGlobalTopK) {
    std::vector<std::shared_ptr<FullTextSearchSplit>> splits = {
        NewSplit("a.index", Range(0, 4), {0.1f, 0.9f, 0.5f, 0.3f, 0.7f}, {Range(0, 4)}),
        NewSplit("b.index", Range(5, 9), {0.8f, 0.2f, 0.6f, 0.4f, 1.0f}, {Range(5, 9)})};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextRead> read, NewBuilder(3)->NewFullTextRead());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> result, read->Read(splits));
    ASSERT_EQ(ToRows(*result), ScoredRows({{1, 0.9f}, {5, 0.8f}, {9, 1.0f}}));

    std::map<std::string, RecordedSearch> searches = FakeIndexState::Instance().Searches();
    ASSERT_EQ(searches.size(), 2u);
    for (const auto& [file_name, search] : searches) {
        ASSERT_EQ(search.limit, 3) << file_name;
        ASSERT_EQ(search.field_name, "content") << file_name;
        ASSERT_EQ(search.query, kQuery) << file_name;
        ASSERT_EQ(search.schema_fields, std::vector<std::string>({"content"})) << file_name;
        ASSERT_FALSE(search.include_row_ids) << file_name;
    }

    FullTextScan::Plan plan(/*snapshot_id=*/1, splits);
    ASSERT_OK_AND_ASSIGN(read, NewBuilder(100)->NewFullTextRead());
    ASSERT_OK_AND_ASSIGN(result, read->Read(plan));
    ASSERT_EQ(ToRows(*result).size(), 10u);
}

TEST_F(DataEvolutionFullTextReadTest, TestSubmissionFailureDrainsShardTasks) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TestHelper> helper,
                         TestHelper::Create(table_path_, {}, false));
    auto row_type =
        arrow::struct_({arrow::field("id", arrow::int32()), arrow::field("content", arrow::utf8()),
                        arrow::field("title", arrow::utf8())});
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch,
        TestHelper::MakeRecordBatch(row_type,
                                    R"([[0, "paimon", "title"], [1, "paimon", "title"],
                                        [2, "paimon", "title"], [3, "paimon", "title"]])",
                                    {}, 0, {}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), 0, std::nullopt));

    constexpr uint32_t kSecondShard = 2;
    constexpr uint32_t kFirstRawManifest = 3;
    for (uint32_t rejected_submission : {kSecondShard, kFirstRawManifest}) {
        SCOPED_TRACE(rejected_submission);
        FakeIndexState::Instance().Reset();
        std::vector<std::shared_ptr<FullTextSearchSplit>> splits = {
            NewSplit("a.index", Range(0, 0), {0.1f}, {Range(0, 0)}),
            NewSplit("b.index", Range(1, 1), {0.2f}, {Range(1, 1)})};
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<RawFullTextSearchSplitImpl> raw_split,
            RawFullTextSearchSplitImpl::Create(1, "content", kFakeIndexType, {Range(2, 3)}, 1, 0));
        splits.push_back(raw_split);
        auto executor = std::make_shared<RejectingSearchExecutor>(rejected_submission);
        auto builder = NewBuilder(3);
        builder->WithExecutor(executor);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextRead> read, builder->NewFullTextRead());
        auto reading = std::async(std::launch::async, [&read, &splits] {
            try {
                (void)read->Read(splits);
                return false;
            } catch (const std::bad_alloc&) {
                return true;
            }
        });
        bool rejected = executor->WaitUntilRejected();
        bool returned_early =
            reading.wait_for(std::chrono::milliseconds(200)) == std::future_status::ready;
        executor->RunAcceptedTasks();
        bool threw = reading.get();
        ASSERT_TRUE(rejected);
        ASSERT_FALSE(returned_early) << "Read exited while shard tasks were still pending";
        ASSERT_TRUE(threw);
        ASSERT_EQ(FakeIndexState::Instance().Searches().size(), rejected_submission - 1);
    }
}

TEST_F(DataEvolutionFullTextReadTest, TestRanksOnlySearchRowRanges) {
    std::vector<std::shared_ptr<FullTextSearchSplit>> splits = {
        NewSplit("a.index", Range(0, 4), {0.1f, 0.9f, 0.5f, 0.3f, 0.7f},
                 {Range(0, 0), Range(3, 4)}),
        NewSplit("b.index", Range(10, 14), {0.8f, 0.2f, 0.6f, 0.4f, 1.0f}, {Range(12, 14)})};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextRead> read, NewBuilder(3)->NewFullTextRead());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> result, read->Read(splits));
    ASSERT_EQ(ToRows(*result), ScoredRows({{4, 0.7f}, {12, 0.6f}, {14, 1.0f}}));

    std::map<std::string, RecordedSearch> searches = FakeIndexState::Instance().Searches();
    ASSERT_EQ(searches.size(), 2u);
    ASSERT_EQ(searches["a.index"].include_row_ids, std::vector<int64_t>({0, 3, 4}));
    ASSERT_EQ(searches["b.index"].include_row_ids, std::vector<int64_t>({2, 3, 4}));
}

TEST_F(DataEvolutionFullTextReadTest, TestFilterRanksOnlyMatchedRows) {
    FakeIndexState::Instance().SetScalarRows("id.index", {1, 2, 7});
    auto scalar_file = NewScalarFile("id.index", Range(0, 9), /*index_field_id=*/0);
    std::vector<std::shared_ptr<FullTextSearchSplit>> splits = {
        NewFilteredSplit("a.index", Range(0, 4), {0.1f, 0.9f, 0.5f, 0.3f, 0.7f}, {scalar_file}),
        NewFilteredSplit("b.index", Range(5, 9), {0.8f, 0.2f, 0.6f, 0.4f, 1.0f}, {scalar_file})};
    ASSERT_OK_AND_ASSIGN(ScoredRows rows, ReadWithFilter(splits, IdEquals(1), /*limit=*/2));
    ASSERT_EQ(rows, ScoredRows({{1, 0.9f}, {7, 0.6f}}));
    std::map<std::string, RecordedSearch> searches = FakeIndexState::Instance().Searches();
    ASSERT_EQ(searches.size(), 2u);
    ASSERT_EQ(searches["a.index"].include_row_ids, std::vector<int64_t>({1, 2}));
    ASSERT_EQ(searches["b.index"].include_row_ids, std::vector<int64_t>({2}));
    ASSERT_EQ(searches["a.index"].limit, 2);

    FakeIndexState::Instance().SetScalarRows("narrow-id.index", {0, 1, 2});
    splits = {NewSplit("narrow.index", Range(0, 4), {0.1f, 0.9f, 0.5f, 0.3f, 0.7f}, {Range(1, 4)},
                       /*index_field_id=*/1, /*extra_field_ids=*/std::nullopt, /*snapshot_id=*/1,
                       kFakeIndexType,
                       {NewScalarFile("narrow-id.index", Range(0, 4), /*index_field_id=*/0)})};
    ASSERT_OK_AND_ASSIGN(rows, ReadWithFilter(splits, IdEquals(1)));
    ASSERT_EQ(rows, ScoredRows({{1, 0.9f}, {2, 0.5f}}));
    ASSERT_EQ(FakeIndexState::Instance().Searches()["narrow.index"].include_row_ids,
              std::vector<int64_t>({1, 2}));

    FakeIndexState::Instance().SetScalarRows("all-id.index", {0, 1});
    splits = {NewFilteredSplit("all.index", Range(0, 1), {0.1f, 0.9f},
                               {NewScalarFile("all-id.index", Range(0, 1), /*index_field_id=*/0)})};
    ASSERT_OK_AND_ASSIGN(rows, ReadWithFilter(splits, IdEquals(1)));
    ASSERT_EQ(rows, ScoredRows({{0, 0.1f}, {1, 0.9f}}));
    ASSERT_FALSE(FakeIndexState::Instance().Searches()["all.index"].include_row_ids);

    FakeIndexState::Instance().Reset();
    FakeIndexState::Instance().SetScalarRows("none-id.index", {});
    splits = {
        NewFilteredSplit("none.index", Range(0, 1), {0.1f, 0.9f},
                         {NewScalarFile("none-id.index", Range(0, 1), /*index_field_id=*/0)})};
    ASSERT_OK_AND_ASSIGN(rows, ReadWithFilter(splits, IdEquals(1)));
    ASSERT_TRUE(rows.empty());
    ASSERT_TRUE(FakeIndexState::Instance().Searches().empty());
}

TEST_F(DataEvolutionFullTextReadTest, TestFilterExcludesRowsThatIndexesCannotDecide) {
    std::vector<float> scores = {0.1f, 0.9f};
    FakeIndexState::Instance().SetScalarRows("multi.index", {0, 1});
    std::vector<std::vector<std::shared_ptr<IndexFileMeta>>> unusable_files = {
        {},
        {NewScalarFile("declining.index", Range(0, 1), /*index_field_id=*/0)},
        {NewScalarFile("multi.index", Range(0, 1), /*index_field_id=*/0, kFakeScalarIndexType,
                       std::vector<int32_t>({2}))}};
    for (const auto& scalar_index_files : unusable_files) {
        std::vector<std::shared_ptr<FullTextSearchSplit>> splits = {
            NewFilteredSplit("a.index", Range(0, 1), scores, scalar_index_files)};
        ASSERT_OK_AND_ASSIGN(ScoredRows rows, ReadWithFilter(splits, IdEquals(1)));
        ASSERT_TRUE(rows.empty());
    }

    FakeIndexState::Instance().SetScalarRows("id.index", {0, 1});
    FakeIndexState::Instance().SetScalarRows("title.index", {0, 1});
    std::vector<std::shared_ptr<FullTextSearchSplit>> id_splits = {
        NewFilteredSplit("a.index", Range(0, 1), scores,
                         {NewScalarFile("id.index", Range(0, 1), /*index_field_id=*/0)})};
    std::vector<std::shared_ptr<FullTextSearchSplit>> title_splits = {
        NewFilteredSplit("a.index", Range(0, 1), scores,
                         {NewScalarFile("title.index", Range(0, 1), /*index_field_id=*/2)})};

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> partly_indexed,
                         PredicateBuilder::And({IdEquals(1), TitleEquals("x")}));
    ASSERT_OK_AND_ASSIGN(ScoredRows rows, ReadWithFilter(id_splits, partly_indexed));
    ASSERT_TRUE(rows.empty());

    const Literal literal(FieldType::STRING, "x", 1);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> contains,
                         PredicateBuilder::Contains(2, "title", FieldType::STRING, literal));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> ends_with,
                         PredicateBuilder::EndsWith(2, "title", FieldType::STRING, literal));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> like,
                         PredicateBuilder::Like(2, "title", FieldType::STRING,
                                                Literal(FieldType::STRING, "x_y", 3)));
    for (const auto& candidate_only : {contains, ends_with, like}) {
        ASSERT_OK_AND_ASSIGN(rows, ReadWithFilter(title_splits, candidate_only));
        ASSERT_TRUE(rows.empty());
    }
    ASSERT_TRUE(FakeIndexState::Instance().Searches().empty());

    ASSERT_OK_AND_ASSIGN(rows, ReadWithFilter(title_splits, TitleEquals("x")));
    ASSERT_EQ(rows, ScoredRows({{0, 0.1f}, {1, 0.9f}}));

    FakeIndexState::Instance().SetScalarRows("partial.index", {0, 1});
    std::vector<std::shared_ptr<FullTextSearchSplit>> partly_covered_splits = {
        NewFilteredSplit("b.index", Range(0, 2), {0.1f, 0.9f, 0.8f},
                         {NewScalarFile("partial.index", Range(0, 1), /*index_field_id=*/0)})};
    ASSERT_OK_AND_ASSIGN(rows, ReadWithFilter(partly_covered_splits, IdEquals(1)));
    ASSERT_EQ(rows, ScoredRows({{0, 0.1f}, {1, 0.9f}}));
}

TEST_F(DataEvolutionFullTextReadTest, TestFilterUnionsIndexesOfDifferentTypes) {
    FakeIndexState::Instance().SetScalarRows("first.index", {1});
    FakeIndexState::Instance().SetScalarRows("second.index", {2});
    auto first = NewScalarFile("first.index", Range(0, 4), /*index_field_id=*/0);
    auto second =
        NewScalarFile("second.index", Range(5, 9), /*index_field_id=*/0, kOtherFakeScalarIndexType);
    std::vector<std::shared_ptr<FullTextSearchSplit>> splits = {NewFilteredSplit(
        "a.index", Range(0, 9), {0.1f, 0.9f, 0.5f, 0.3f, 0.7f, 0.8f, 0.2f, 0.6f, 0.4f, 1.0f},
        {first, second})};
    ASSERT_OK_AND_ASSIGN(ScoredRows rows, ReadWithFilter(splits, IdEquals(1)));
    ASSERT_EQ(rows, ScoredRows({{1, 0.9f}, {7, 0.6f}}));
    ASSERT_EQ(FakeIndexState::Instance().Searches()["a.index"].include_row_ids,
              std::vector<int64_t>({1, 7}));
}

TEST_F(DataEvolutionFullTextReadTest, TestIncludeRowIds) {
    auto row_ids_of = [](const std::optional<RoaringBitmap64>& bitmap) {
        std::vector<int64_t> row_ids;
        for (auto iter = bitmap->Begin(); iter != bitmap->End(); ++iter) {
            row_ids.push_back(*iter);
        }
        return row_ids;
    };
    std::vector<float> scores(10, 0.1f);
    auto split = std::dynamic_pointer_cast<IndexFullTextSearchSplit>(
        NewSplit("a.index", Range(10, 19), scores, {Range(10, 12), Range(17, 19)}));
    ASSERT_TRUE(split);
    std::optional<RoaringBitmap64> row_ids =
        DataEvolutionFullTextRead::IncludeRowIds(*split, /*eligible_rows=*/nullptr);
    ASSERT_TRUE(row_ids);
    ASSERT_EQ(row_ids_of(row_ids), std::vector<int64_t>({10, 11, 12, 17, 18, 19}));
    RoaringBitmap64 live_rows = RoaringBitmap64::From({0, 11, 12, 15, 18, 25});
    row_ids = DataEvolutionFullTextRead::IncludeRowIds(*split, &live_rows);
    ASSERT_TRUE(row_ids);
    ASSERT_EQ(row_ids_of(row_ids), std::vector<int64_t>({11, 12, 18}));
    RoaringBitmap64 no_live_rows_in_split = RoaringBitmap64::From({0, 15, 16});
    row_ids = DataEvolutionFullTextRead::IncludeRowIds(*split, &no_live_rows_in_split);
    ASSERT_TRUE(row_ids);
    ASSERT_TRUE(row_ids->IsEmpty());

    auto whole_split = std::dynamic_pointer_cast<IndexFullTextSearchSplit>(
        NewSplit("b.index", Range(10, 19), scores, {Range(10, 19)}));
    ASSERT_TRUE(whole_split);
    ASSERT_FALSE(DataEvolutionFullTextRead::IncludeRowIds(*whole_split, /*eligible_rows=*/nullptr));
    RoaringBitmap64 all_rows;
    all_rows.AddRange(0, 30);
    ASSERT_FALSE(DataEvolutionFullTextRead::IncludeRowIds(*whole_split, &all_rows));
    ASSERT_TRUE(DataEvolutionFullTextRead::IncludeRowIds(*whole_split, &live_rows));
    RoaringBitmap64 empty_live_rows;
    row_ids = DataEvolutionFullTextRead::IncludeRowIds(*whole_split, &empty_live_rows);
    ASSERT_TRUE(row_ids);
    ASSERT_TRUE(row_ids->IsEmpty());

    const int64_t max_row_id = std::numeric_limits<int64_t>::max();
    auto widest_split = std::dynamic_pointer_cast<IndexFullTextSearchSplit>(
        NewSplit("widest.index", Range(1, max_row_id), /*scores=*/{}, {Range(1, max_row_id)}));
    ASSERT_TRUE(widest_split);
    ASSERT_FALSE(
        DataEvolutionFullTextRead::IncludeRowIds(*widest_split, /*eligible_rows=*/nullptr));
    RoaringBitmap64 sparse_live_rows = RoaringBitmap64::From({0, 5, 20, max_row_id});
    row_ids = DataEvolutionFullTextRead::IncludeRowIds(*widest_split, &sparse_live_rows);
    ASSERT_TRUE(row_ids);
    ASSERT_EQ(row_ids_of(row_ids), std::vector<int64_t>({5, 20, max_row_id}));
    auto wide_split = std::dynamic_pointer_cast<IndexFullTextSearchSplit>(
        NewSplit("wide.index", Range(1, max_row_id), /*scores=*/{},
                 {Range(1, 10), Range(max_row_id - 10, max_row_id)}));
    ASSERT_TRUE(wide_split);
    row_ids = DataEvolutionFullTextRead::IncludeRowIds(*wide_split, &sparse_live_rows);
    ASSERT_TRUE(row_ids);
    ASSERT_EQ(row_ids_of(row_ids), std::vector<int64_t>({5, max_row_id}));
}

TEST_F(DataEvolutionFullTextReadTest, TestReadsEachSplitWithItsOwnIndexFields) {
    std::vector<std::shared_ptr<FullTextSearchSplit>> splits = {
        NewSplit("dedicated.index", Range(100, 102), {0.1f, 0.5f, 0.2f}, {Range(100, 102)}),
        NewSplit("multi.index", Range(200, 202), {0.3f, 0.4f, 0.6f}, {Range(200, 202)},
                 /*index_field_id=*/2, std::vector<int32_t>({1}))};
    SchemaManager schemas(dir_->GetFileSystem(), table_path_);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> planned_schema,
                         schemas.ReadSchema(TableSchema::FIRST_SCHEMA_ID));
    auto fields = planned_schema->Fields();
    fields[2] = DataField(2, arrow::field("renamed_title", arrow::utf8()));
    ASSERT_OK(TestHelper::WriteNextSchema(dir_->GetFileSystem(), table_path_, fields,
                                          planned_schema->HighestFieldId(),
                                          planned_schema->Options()));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextRead> read, NewBuilder(3)->NewFullTextRead());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> result, read->Read(splits));
    ASSERT_EQ(ToRows(*result), ScoredRows({{101, 0.5f}, {201, 0.4f}, {202, 0.6f}}));
    std::map<std::string, RecordedSearch> searches = FakeIndexState::Instance().Searches();
    ASSERT_EQ(searches.size(), 2u);
    ASSERT_EQ(searches["dedicated.index"].schema_fields, std::vector<std::string>({"content"}));
    ASSERT_EQ(searches["multi.index"].schema_fields,
              std::vector<std::string>({"title", "content"}));
    for (const auto& [file_name, search] : searches) {
        ASSERT_EQ(search.field_name, "content") << file_name;
        ASSERT_FALSE(search.include_row_ids) << file_name;
    }
}

TEST_F(DataEvolutionFullTextReadTest, TestRejectsInvalidSplits) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextRead> read, NewBuilder(3)->NewFullTextRead());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> empty, read->Read({}));
    ASSERT_TRUE(ToRows(*empty).empty());

    auto split = NewSplit("a.index", Range(0, 1), {0.1f, 0.2f}, {Range(0, 1)});
    auto other_snapshot = NewSplit("b.index", Range(2, 3), {0.1f, 0.2f}, {Range(2, 3)},
                                   /*index_field_id=*/1, std::nullopt, /*snapshot_id=*/2);
    ASSERT_NOK_WITH_MSG(read->Read({split, other_snapshot}),
                        "planned from snapshots 1 and 2 cannot be read together");
    auto* evolution_read = dynamic_cast<DataEvolutionFullTextRead*>(read.get());
    ASSERT_NE(evolution_read, nullptr);
    ASSERT_NOK_WITH_MSG(evolution_read->Read({split}, BuildTestSnapshot(2)),
                        "full-text search splits do not refer to the planned snapshot");
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<RawFullTextSearchSplitImpl> raw_split,
        RawFullTextSearchSplitImpl::Create(1, "content", kFakeIndexType, {Range(2, 3)}, 1, 0));
    ASSERT_NOK_WITH_MSG(read->Read({raw_split, other_snapshot}),
                        "planned from snapshots 1 and 2 cannot be read together");
    ASSERT_NOK_WITH_MSG(read->Read({other_snapshot, raw_split}),
                        "planned from snapshots 2 and 1 cannot be read together");
    ASSERT_OK_AND_ASSIGN(
        auto second_schema_split,
        RawFullTextSearchSplitImpl::Create(1, "content", kFakeIndexType, {Range(4, 5)}, 1, 1));
    ASSERT_NOK_WITH_MSG(read->Read({raw_split, second_schema_split}),
                        "planned with schemas 0 and 1 cannot be read together");
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<RawFullTextSearchSplitImpl> other_backend,
        RawFullTextSearchSplitImpl::Create(1, "content", "lucene-fts", {Range(4, 5)}, 1, 0));
    ASSERT_NOK_WITH_MSG(read->Read({raw_split, other_backend}),
                        "cannot combine raw full-text splits with index types");
    ASSERT_NOK_WITH_MSG(read->Read({nullptr}), "cannot cast to an index or raw split");

    FullTextSearchBuilder title_builder(table_path_);
    title_builder.SetQuery("title", kQuery).SetLimit(3);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextRead> title_read, title_builder.NewFullTextRead());
    ASSERT_NOK_WITH_MSG(title_read->Read({split}),
                        "a split of column content cannot be read by a full-text search of "
                        "column title");
    ASSERT_NOK_WITH_MSG(title_read->Read({raw_split}),
                        "a split of column content cannot be read by a full-text search of "
                        "column title");

    auto unknown_type = NewSplit("c.index", Range(0, 15), std::vector<float>(16, 0.1f),
                                 {Range(0, 1), Range(4, 5), Range(8, 9), Range(12, 13)},
                                 /*index_field_id=*/1, std::nullopt, /*snapshot_id=*/1,
                                 /*index_type=*/"no-such-index");
    auto failed = read->Read({unknown_type});
    ASSERT_NOK_WITH_MSG(failed,
                        "no global indexer is registered for index type no-such-index; while "
                        "searching the split of column content in snapshot 1 over rows [0, 15] "
                        "with no-such-index index files [c.index]");
    ASSERT_NOK_WITH_MSG(failed, "schema 0, 4 search ranges, first [[0, 1], [4, 5], [8, 9]]");
    ASSERT_EQ(failed.status().message().find("[12, 13]"), std::string::npos);
    ASSERT_OK_AND_ASSIGN(raw_split,
                         RawFullTextSearchSplitImpl::Create(
                             1, "content", "no-such-index",
                             {Range(2, 3), Range(6, 7), Range(10, 11), Range(14, 15)}, 1, 0));
    failed = read->Read({raw_split});
    ASSERT_NOK_WITH_MSG(
        failed,
        "while searching column content in snapshot 1 with a temporary no-such-index "
        "index over 4 unindexed row ranges, first [[2, 3], [6, 7], [10, 11]]");
    ASSERT_EQ(failed.status().message().find("[14, 15]"), std::string::npos);
}

TEST_F(DataEvolutionFullTextReadTest, TestRejectsSplitOfReplacedColumn) {
    std::vector<std::shared_ptr<FullTextSearchSplit>> splits = {
        NewSplit("a.index", Range(0, 1), {0.1f, 0.2f}, {Range(0, 1)}),
        NewSplit("multi.index", Range(2, 3), {0.1f, 0.2f}, {Range(2, 3)},
                 /*index_field_id=*/2, std::vector<int32_t>({1}))};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextRead> read, NewBuilder(3)->NewFullTextRead());
    ASSERT_OK(read->Read(splits));

    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<RawFullTextSearchSplitImpl> raw_split,
        RawFullTextSearchSplitImpl::Create(1, "content", kFakeIndexType, {Range(4, 5)}, 1, 0));
    ASSERT_OK_AND_ASSIGN(std::string bytes,
                         FullTextSearchSplit::Serialize(raw_split, GetDefaultPool()));
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<FullTextSearchSplit> received_raw_split,
        FullTextSearchSplit::Deserialize(bytes.data(), bytes.size(), GetDefaultPool()));

    auto fs = dir_->GetFileSystem();
    SchemaManager schemas(fs, table_path_);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableSchema> planned_schema,
                         schemas.ReadSchema(TableSchema::FIRST_SCHEMA_ID));
    auto fields = planned_schema->Fields();
    const auto content = fields[1].ArrowField();
    fields[1] = DataField(1, arrow::field("old_content", arrow::utf8()));
    fields.emplace_back(3, content);
    ASSERT_OK(TestHelper::WriteNextSchema(fs, table_path_, fields, 3, planned_schema->Options()));

    ASSERT_OK_AND_ASSIGN(read, NewBuilder(3)->NewFullTextRead());
    for (const auto& split : splits) {
        ASSERT_NOK_WITH_MSG(read->Read({split}),
                            "a split of column content does not index its field id 3");
    }
    ASSERT_NOK_WITH_MSG(read->Read({received_raw_split}),
                        "a raw split of column content was planned for field id 1");

    fields.pop_back();
    fields[2] = DataField(2, content);
    ASSERT_OK(TestHelper::WriteNextSchema(fs, table_path_, fields, 3, planned_schema->Options()));
    ASSERT_OK_AND_ASSIGN(read, NewBuilder(3)->NewFullTextRead());
    ASSERT_NOK_WITH_MSG(read->Read({splits.back()}),
                        "planned for field id 1, but the column now has field id 2");
}

TEST_F(DataEvolutionFullTextReadTest, TestBuilderValidatesSettings) {
    FullTextSearchBuilder no_query(table_path_);
    no_query.SetLimit(3);
    ASSERT_NOK_WITH_MSG(no_query.NewFullTextScan(), "Query must be set via SetQuery()");
    ASSERT_NOK_WITH_MSG(no_query.NewFullTextRead(), "Query must be set via SetQuery()");

    FullTextSearchBuilder no_limit(table_path_);
    no_limit.SetQuery("content", kQuery);
    ASSERT_OK(no_limit.NewFullTextScan());
    ASSERT_NOK_WITH_MSG(no_limit.NewFullTextRead(), "Limit must be positive");
    ASSERT_NOK_WITH_MSG(NewBuilder(0)->NewFullTextRead(), "Limit must be positive");
    ASSERT_NOK_WITH_MSG(NewBuilder(0)->ExecuteLocal(), "Limit must be positive");

    std::unique_ptr<FullTextSearchBuilder> no_pool = NewBuilder(3);
    no_pool->WithMemoryPool(nullptr);
    ASSERT_NOK_WITH_MSG(no_pool->NewFullTextScan(), "memory pool is null pointer");

    std::unique_ptr<FullTextSearchBuilder> full_mode = NewBuilder(3);
    full_mode->AddOption(Options::GLOBAL_INDEX_SEARCH_MODE, "full");
    ASSERT_OK(full_mode->NewFullTextScan());
    ASSERT_OK(full_mode->NewFullTextRead());
    full_mode->AddOption(Options::QUERY_AUTH_ENABLED, "true");
    ASSERT_NOK_WITH_MSG(full_mode->NewFullTextScan(), "Full-text search is not supported");
    ASSERT_NOK_WITH_MSG(full_mode->NewFullTextRead(), "Full-text search is not supported");
    std::unique_ptr<FullTextSearchBuilder> invalid_mode = NewBuilder(3);
    invalid_mode->AddOption(Options::FULL_TEXT_INDEX_SEARCH_MODE, "invalid");
    ASSERT_NOK_WITH_MSG(invalid_mode->NewFullTextScan(),
                        "invalid full-text-index.search-mode: invalid");

    for (const char* thread_num : {"0", "-1"}) {
        std::unique_ptr<FullTextSearchBuilder> no_thread = NewBuilder(3);
        no_thread->AddOption(Options::GLOBAL_INDEX_THREAD_NUM, thread_num);
        ASSERT_NOK_WITH_MSG(no_thread->NewFullTextRead(), "invalid global index thread number");
    }

    FullTextSearchBuilder missing_column(table_path_);
    missing_column.SetQuery("missing", kQuery).SetLimit(3);
    ASSERT_NOK_WITH_MSG(missing_column.NewFullTextScan(), "Text column 'missing' does not exist.");

    FullTextSearchBuilder missing_table(PathUtil::JoinPath(dir_->Str(), "foo.db/missing"));
    missing_table.SetQuery("content", kQuery).SetLimit(3);
    ASSERT_NOK_WITH_MSG(missing_table.NewFullTextScan(), "schema file not found");

    std::unique_ptr<FullTextSearchBuilder> missing_field = NewBuilder(3);
    missing_field->WithFilter(
        PredicateBuilder::Equal(/*field_index=*/0, "missing", FieldType::INT, Literal(1)));
    ASSERT_NOK_WITH_MSG(missing_field->NewFullTextScan(), "field missing does not exist in schema");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextRead> worker, missing_field->NewFullTextRead());
    auto split = NewSplit("a.index", Range(0, 0), {1.0f}, {Range(0, 0)});
    ASSERT_NOK_WITH_MSG(worker->Read({split}), "field missing does not exist in schema");

    std::unique_ptr<FullTextSearchBuilder> row_id_field = NewBuilder(3);
    row_id_field->WithFilter(PredicateBuilder::Equal(
        /*field_index=*/0, "_ROW_ID", FieldType::BIGINT, Literal(static_cast<int64_t>(1))));
    ASSERT_NOK_WITH_MSG(row_id_field->NewFullTextScan(),
                        "Predicate on system field '_ROW_ID' are not supported");

    std::unique_ptr<FullTextSearchBuilder> wrong_type = NewBuilder(3);
    wrong_type->WithFilter(PredicateBuilder::Equal(/*field_index=*/0, "id", FieldType::STRING,
                                                   Literal(FieldType::STRING, "x", 1)));
    ASSERT_NOK_WITH_MSG(wrong_type->NewFullTextScan(), "mismatches predicate field type");

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Predicate> full_text_match,
                         PredicateBuilder::FullTextMatch(
                             /*field_index=*/2, FieldType::STRING,
                             std::make_shared<FullTextMatch>("title", kQuery)));
    std::unique_ptr<FullTextSearchBuilder> with_match = NewBuilder(3);
    with_match->WithFilter(full_text_match);
    ASSERT_NOK_WITH_MSG(with_match->NewFullTextScan(),
                        "FullTextMatch predicate execution is not implemented yet");

    std::unique_ptr<FullTextSearchBuilder> scalar_full_mode = NewBuilder(3);
    scalar_full_mode->AddOption(Options::SCALAR_INDEX_SEARCH_MODE, "full");
    ASSERT_OK(scalar_full_mode->NewFullTextScan());
    scalar_full_mode->WithFilter(IdEquals(1));
    ASSERT_OK(scalar_full_mode->NewFullTextScan());
    ASSERT_OK(scalar_full_mode->NewFullTextRead());

    std::unique_ptr<FullTextSearchBuilder> null_filter = NewBuilder(3);
    null_filter->WithFilter(nullptr);
    ASSERT_OK(null_filter->NewFullTextScan());
}

TEST_F(DataEvolutionFullTextReadTest, TestBuilderRejectsPrimaryKeyFullTextIndex) {
    auto schema = arrow::schema({arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("content", arrow::utf8()),
                                 arrow::field("title", arrow::utf8())});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> catalog, Catalog::Create(dir_->Str(), {}));
    int32_t table_index = 0;
    for (const std::string& columns_key :
         {std::string(Options::PK_FULL_TEXT_INDEX_COLUMNS),
          std::string(Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMN),
          std::string(Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS)}) {
        SCOPED_TRACE(columns_key);
        ::ArrowSchema c_schema;
        ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
        std::string table_name = fmt::format("pk_{}", table_index++);
        ASSERT_OK(catalog->CreateTable(Identifier("foo", table_name), &c_schema,
                                       /*partition_keys=*/{}, /*primary_keys=*/{"id"},
                                       {{Options::FILE_FORMAT, "parquet"},
                                        {Options::FILE_SYSTEM, "local"},
                                        {Options::BUCKET, "1"},
                                        {Options::DELETION_VECTORS_ENABLED, "true"},
                                        {columns_key, "content"}},
                                       /*ignore_if_exists=*/false));
        FullTextSearchBuilder builder(PathUtil::JoinPath(dir_->Str(), "foo.db/" + table_name));
        builder.SetQuery("content", kQuery).SetLimit(3);
        ASSERT_NOK_WITH_MSG(builder.NewFullTextScan(),
                            "with a primary-key full-text index is not supported yet");
        ASSERT_NOK_WITH_MSG(builder.NewFullTextRead(),
                            "with a primary-key full-text index is not supported yet");
        FullTextSearchBuilder unindexed_builder(
            PathUtil::JoinPath(dir_->Str(), "foo.db/" + table_name));
        unindexed_builder.SetQuery("title", kQuery).SetLimit(3);
        ASSERT_OK(unindexed_builder.NewFullTextScan());
        ASSERT_OK(unindexed_builder.NewFullTextRead());
    }

    ::ArrowSchema cleared_pk_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &cleared_pk_schema).ok());
    ASSERT_OK(catalog->CreateTable(Identifier("foo", "pk_cleared"), &cleared_pk_schema,
                                   /*partition_keys=*/{}, /*primary_keys=*/{"id"},
                                   {{Options::FILE_FORMAT, "parquet"},
                                    {Options::FILE_SYSTEM, "local"},
                                    {Options::BUCKET, "1"},
                                    {Options::DELETION_VECTORS_ENABLED, "true"},
                                    {Options::PK_FULL_TEXT_INDEX_COLUMNS, "content"},
                                    {Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "   "}},
                                   /*ignore_if_exists=*/false));
    FullTextSearchBuilder cleared_pk_builder(PathUtil::JoinPath(dir_->Str(), "foo.db/pk_cleared"));
    cleared_pk_builder.SetQuery("content", kQuery).SetLimit(3);
    ASSERT_OK(cleared_pk_builder.NewFullTextScan());
    ASSERT_OK(cleared_pk_builder.NewFullTextRead());
}

TEST_F(DataEvolutionFullTextReadTest, TestBuilderRespectsDynamicPrimaryKeyFullTextOptions) {
    auto schema = arrow::schema({arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("content", arrow::utf8()),
                                 arrow::field("title", arrow::utf8())});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> catalog, Catalog::Create(dir_->Str(), {}));

    ::ArrowSchema plain_pk_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &plain_pk_schema).ok());
    ASSERT_OK(catalog->CreateTable(Identifier("foo", "pk_plain"), &plain_pk_schema,
                                   /*partition_keys=*/{}, /*primary_keys=*/{"id"},
                                   {{Options::FILE_FORMAT, "parquet"},
                                    {Options::FILE_SYSTEM, "local"},
                                    {Options::BUCKET, "1"},
                                    {Options::DELETION_VECTORS_ENABLED, "true"}},
                                   /*ignore_if_exists=*/false));
    std::string plain_pk_path = PathUtil::JoinPath(dir_->Str(), "foo.db/pk_plain");
    {
        FullTextSearchBuilder builder(plain_pk_path);
        builder.SetQuery("content", kQuery)
            .SetLimit(3)
            .AddOption(Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "content");
        ASSERT_NOK_WITH_MSG(builder.NewFullTextScan(),
                            "with a primary-key full-text index is not supported yet");
        ASSERT_NOK_WITH_MSG(builder.NewFullTextRead(),
                            "with a primary-key full-text index is not supported yet");
    }
    {
        FullTextSearchBuilder builder(plain_pk_path);
        builder.SetQuery("content", kQuery)
            .SetLimit(3)
            .SetOptions({{Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMN, "content"}});
        ASSERT_NOK_WITH_MSG(builder.NewFullTextScan(),
                            "with a primary-key full-text index is not supported yet");
        ASSERT_NOK_WITH_MSG(builder.NewFullTextRead(),
                            "with a primary-key full-text index is not supported yet");
    }

    ::ArrowSchema persisted_pk_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &persisted_pk_schema).ok());
    ASSERT_OK(catalog->CreateTable(Identifier("foo", "pk_persisted_ft"), &persisted_pk_schema,
                                   /*partition_keys=*/{}, /*primary_keys=*/{"id"},
                                   {{Options::FILE_FORMAT, "parquet"},
                                    {Options::FILE_SYSTEM, "local"},
                                    {Options::BUCKET, "1"},
                                    {Options::DELETION_VECTORS_ENABLED, "true"},
                                    {Options::PK_FULL_TEXT_INDEX_COLUMNS, "content"}},
                                   /*ignore_if_exists=*/false));
    std::string persisted_pk_path = PathUtil::JoinPath(dir_->Str(), "foo.db/pk_persisted_ft");
    {
        FullTextSearchBuilder builder(persisted_pk_path);
        builder.SetQuery("content", kQuery)
            .SetLimit(3)
            .AddOption(Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "");
        ASSERT_OK(builder.NewFullTextScan());
        ASSERT_OK(builder.NewFullTextRead());
    }
    {
        FullTextSearchBuilder builder(persisted_pk_path);
        builder.SetQuery("content", kQuery)
            .SetLimit(3)
            .AddOption(Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "title");
        ASSERT_OK(builder.NewFullTextScan());
        ASSERT_OK(builder.NewFullTextRead());
    }
    {
        FullTextSearchBuilder builder(persisted_pk_path);
        builder.SetQuery("title", kQuery)
            .SetLimit(3)
            .AddOption(Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "title");
        ASSERT_NOK_WITH_MSG(builder.NewFullTextScan(),
                            "with a primary-key full-text index is not supported yet");
        ASSERT_NOK_WITH_MSG(builder.NewFullTextRead(),
                            "with a primary-key full-text index is not supported yet");
    }
    {
        FullTextSearchBuilder builder(persisted_pk_path);
        builder.SetQuery("content", kQuery)
            .SetLimit(3)
            .AddOption("fields.content.index-options", "not-json");
        ASSERT_NOK_WITH_MSG(builder.NewFullTextScan(),
                            "fields.content.index-options must be a JSON object of option "
                            "key-value pairs.");
        ASSERT_NOK_WITH_MSG(builder.NewFullTextRead(),
                            "fields.content.index-options must be a JSON object of option "
                            "key-value pairs.");
    }

    const auto fs = dir_->GetFileSystem();
    SnapshotManager persisted_snapshots(fs, persisted_pk_path);
    ASSERT_OK_AND_ASSIGN(std::string snapshot_json, BuildTestSnapshot(1).ToJsonString());
    ASSERT_OK(fs->WriteFile(persisted_snapshots.SnapshotPath(1), snapshot_json, false));
    SchemaManager persisted_schemas(fs, persisted_pk_path);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> next_schema,
                         TableSchema::Create(/*schema_id=*/1, schema, /*partition_keys=*/{},
                                             /*primary_keys=*/{"id"},
                                             {{Options::FILE_FORMAT, "parquet"},
                                              {Options::FILE_SYSTEM, "local"},
                                              {Options::BUCKET, "1"},
                                              {Options::DELETION_VECTORS_ENABLED, "true"}}));
    ASSERT_OK_AND_ASSIGN(std::string next_schema_json, next_schema->ToJsonString());
    ASSERT_OK(fs->WriteFile(persisted_schemas.ToSchemaPath(1), next_schema_json, false));
    {
        FullTextSearchBuilder builder(persisted_pk_path);
        builder.SetQuery("content", kQuery).SetLimit(3).AddOption(Options::SCAN_SNAPSHOT_ID, "1");
        ASSERT_NOK_WITH_MSG(builder.NewFullTextScan(),
                            "with a primary-key full-text index is not supported yet");
        ASSERT_NOK_WITH_MSG(builder.NewFullTextRead(),
                            "with a primary-key full-text index is not supported yet");
    }
    {
        FullTextSearchBuilder builder(persisted_pk_path);
        builder.SetQuery("content", kQuery)
            .SetLimit(3)
            .AddOption(Options::SCAN_SNAPSHOT_ID, "1")
            .AddOption(Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "");
        ASSERT_OK(builder.NewFullTextScan());
        ASSERT_OK(builder.NewFullTextRead());
    }
    {
        FullTextSearchBuilder builder(persisted_pk_path);
        builder.SetQuery("title", kQuery)
            .SetLimit(3)
            .AddOption(Options::SCAN_SNAPSHOT_ID, "1")
            .AddOption(Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "title");
        ASSERT_NOK_WITH_MSG(builder.NewFullTextScan(),
                            "with a primary-key full-text index is not supported yet");
        ASSERT_NOK_WITH_MSG(builder.NewFullTextRead(),
                            "with a primary-key full-text index is not supported yet");
    }
}

TEST_F(DataEvolutionFullTextReadTest, TestBuilderRejectsInvalidPrimaryKeyFullTextDeclarations) {
    auto schema = arrow::schema({arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("content", arrow::utf8())});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> catalog, Catalog::Create(dir_->Str(), {}));
    ::ArrowSchema dup_empty_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &dup_empty_schema).ok());
    ASSERT_OK(catalog->CreateTable(Identifier("foo", "pk_dup_empty"), &dup_empty_schema,
                                   /*partition_keys=*/{}, /*primary_keys=*/{"id"},
                                   {{Options::FILE_FORMAT, "parquet"},
                                    {Options::FILE_SYSTEM, "local"},
                                    {Options::BUCKET, "1"},
                                    {Options::DELETION_VECTORS_ENABLED, "true"},
                                    {Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, ","}},
                                   /*ignore_if_exists=*/false));
    FullTextSearchBuilder dup_empty_builder(PathUtil::JoinPath(dir_->Str(), "foo.db/pk_dup_empty"));
    dup_empty_builder.SetQuery("content", kQuery).SetLimit(3);
    ASSERT_NOK_WITH_MSG(dup_empty_builder.NewFullTextScan(),
                        "global-index.full-text.index-columns contains duplicate column ''.");
    ASSERT_NOK_WITH_MSG(dup_empty_builder.NewFullTextRead(),
                        "global-index.full-text.index-columns contains duplicate column ''.");
}

TEST_F(DataEvolutionFullTextReadTest, TestBuilderAllowsFullTextOptionsOnNonPrimaryKeyTables) {
    auto schema = arrow::schema({arrow::field("id", arrow::int32(), /*nullable=*/false),
                                 arrow::field("content", arrow::utf8())});
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> catalog, Catalog::Create(dir_->Str(), {}));
    ::ArrowSchema append_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &append_schema).ok());
    ASSERT_OK(catalog->CreateTable(Identifier("foo", "append_ft"), &append_schema,
                                   /*partition_keys=*/{}, /*primary_keys=*/{},
                                   {{Options::FILE_FORMAT, "parquet"},
                                    {Options::FILE_SYSTEM, "local"},
                                    {Options::BUCKET, "-1"},
                                    {Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "content"}},
                                   /*ignore_if_exists=*/false));
    FullTextSearchBuilder append_builder(PathUtil::JoinPath(dir_->Str(), "foo.db/append_ft"));
    append_builder.SetQuery("content", kQuery).SetLimit(3);
    ASSERT_OK(append_builder.NewFullTextScan());
    ASSERT_OK(append_builder.NewFullTextRead());

    ::ArrowSchema de_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &de_schema).ok());
    ASSERT_OK(catalog->CreateTable(Identifier("foo", "de_ft"), &de_schema, /*partition_keys=*/{},
                                   /*primary_keys=*/{},
                                   {{Options::FILE_FORMAT, "parquet"},
                                    {Options::FILE_SYSTEM, "local"},
                                    {Options::BUCKET, "-1"},
                                    {Options::ROW_TRACKING_ENABLED, "true"},
                                    {Options::DATA_EVOLUTION_ENABLED, "true"},
                                    {Options::GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS, "content"}},
                                   /*ignore_if_exists=*/false));
    FullTextSearchBuilder de_builder(PathUtil::JoinPath(dir_->Str(), "foo.db/de_ft"));
    de_builder.SetQuery("content", kQuery).SetLimit(3);
    ASSERT_OK(de_builder.NewFullTextScan());
    ASSERT_OK(de_builder.NewFullTextRead());
}

TEST_F(DataEvolutionFullTextReadTest, TestResolvesPlanSnapshot) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FullTextScan> scan, NewBuilder(3)->NewFullTextScan());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FullTextScan::Plan> plan, scan->CreatePlan());
    ASSERT_FALSE(plan->SnapshotId());
    ASSERT_TRUE(plan->Splits().empty());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ScoredGlobalIndexResult> result,
                         NewBuilder(3)->ExecuteLocal());
    ASSERT_TRUE(ToRows(*result).empty());

    std::vector<std::tuple<std::string, std::string, std::string>> unavailable_snapshots = {
        {"", Options::SCAN_SNAPSHOT_ID, "snapshot-1"},
        {"", Options::SCAN_TAG_NAME, "Tag '1' doesn't exist."},
        {"", Options::SCAN_TIMESTAMP,
         "There is currently no snapshot earlier than or equal to timestamp"},
        {"", Options::SCAN_TIMESTAMP_MILLIS,
         "There is currently no snapshot earlier than or equal to timestamp [1]"},
        {"from-snapshot", Options::SCAN_TAG_NAME, "Tag '1' doesn't exist."},
        {"from-snapshot-full", Options::SCAN_SNAPSHOT_ID, "snapshot-1"},
        {"from-timestamp", Options::SCAN_TIMESTAMP_MILLIS,
         "There is currently no snapshot earlier than or equal to timestamp [1]"}};
    for (const auto& [mode, key, error] : unavailable_snapshots) {
        SCOPED_TRACE(mode + " " + key);
        std::unique_ptr<FullTextSearchBuilder> builder = NewBuilder(3);
        if (!mode.empty()) {
            builder->AddOption(Options::SCAN_MODE, mode);
        }
        builder->AddOption(key, key == Options::SCAN_TIMESTAMP ? "2023-06-01 00:00:00" : "1");
        ASSERT_OK_AND_ASSIGN(scan, builder->NewFullTextScan());
        ASSERT_NOK_WITH_MSG(scan->CreatePlan(), error);
        ASSERT_OK(builder->NewFullTextRead());
    }

    auto builder = NewBuilder(3);
    builder->AddOption(Options::SCAN_MODE, "latest-full").AddOption(Options::SCAN_SNAPSHOT_ID, "1");
    const std::string error =
        "scan.snapshot-id must be null when you use latest-full for scan.mode";
    ASSERT_OK_AND_ASSIGN(scan, builder->NewFullTextScan());
    ASSERT_NOK_WITH_MSG(scan->CreatePlan(), error);
    ASSERT_NOK_WITH_MSG(builder->NewFullTextRead(), error);
}

TEST_F(DataEvolutionFullTextReadTest, TestReplansTagAndTimestamp) {
    const auto fs = dir_->GetFileSystem();
    SnapshotManager snapshots(fs, table_path_);
    const auto tag_path = TagManager(fs, table_path_).TagPath("current");
    auto publish = [&](int64_t id) {
        ASSERT_OK_AND_ASSIGN(std::string json, BuildTestSnapshot(id).ToJsonString());
        ASSERT_OK(fs->WriteFile(snapshots.SnapshotPath(id), json, false));
        ASSERT_OK(fs->WriteFile(tag_path, json, true));
    };
    ASSERT_NO_FATAL_FAILURE(publish(1));
    auto new_scan = [&](const char* key, const std::string& value) {
        return NewBuilder(3)->AddOption(key, value).NewFullTextScan();
    };
    ASSERT_OK_AND_ASSIGN(auto tag_scan, new_scan(Options::SCAN_TAG_NAME, "current"));
    ASSERT_OK_AND_ASSIGN(auto timestamp_scan,
                         new_scan(Options::SCAN_TIMESTAMP_MILLIS,
                                  std::to_string(BuildTestSnapshot(1).TimeMillis())));
    ASSERT_OK_AND_ASSIGN(auto fixed_scan, new_scan(Options::SCAN_SNAPSHOT_ID, "1"));
    auto check_plans = [&](int64_t latest) {
        ASSERT_OK_AND_ASSIGN(auto tag_plan, tag_scan->CreatePlan());
        EXPECT_EQ(tag_plan->SnapshotId(), latest);
        ASSERT_OK_AND_ASSIGN(auto timestamp_plan, timestamp_scan->CreatePlan());
        EXPECT_EQ(timestamp_plan->SnapshotId(), latest);
    };
    ASSERT_NO_FATAL_FAILURE(check_plans(1));
    ASSERT_NO_FATAL_FAILURE(publish(2));
    ASSERT_NO_FATAL_FAILURE(check_plans(2));
    ASSERT_OK_AND_ASSIGN(auto fixed_plan, fixed_scan->CreatePlan());
    ASSERT_EQ(fixed_plan->SnapshotId(), 1);
}

}  // namespace paimon::test
