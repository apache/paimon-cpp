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

#include "paimon/common/global_index/union_global_index_reader.h"

#include <chrono>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <stdexcept>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "paimon/common/global_index/offset_global_index_reader.h"
#include "paimon/common/global_index/sorted_file_global_index_reader.h"
#include "paimon/executor.h"
#include "paimon/global_index/bitmap_global_index_result.h"
#include "paimon/global_index/bitmap_scored_global_index_result.h"
#include "paimon/predicate/full_text_search.h"
#include "paimon/predicate/literal.h"
#include "paimon/testing/mock/mock_global_index_reader.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/utils/roaring_bitmap64.h"

namespace paimon::test {
class FakeSortedFileGlobalIndexReader : public SortedFileGlobalIndexReader {
 public:
    FakeSortedFileGlobalIndexReader(
        std::map<std::string, std::shared_ptr<GlobalIndexReader>>&& readers,
        std::shared_ptr<Executor> executor)
        : SortedFileGlobalIndexReader(/*file_selector=*/nullptr,
                                      /*fallback_scan_max_size=*/0,
                                      /*total_row_count=*/0, std::move(executor)),
          readers_(std::move(readers)) {}

    Result<std::shared_ptr<GlobalIndexResult>> VisitSelectedFilesForTest(
        const std::vector<GlobalIndexIOMeta>& files) {
        return VisitSelectedFiles(files, [](const std::shared_ptr<GlobalIndexReader>& reader) {
            return reader->VisitIsNotNull();
        });
    }

    Result<std::shared_ptr<ScoredGlobalIndexResult>> VisitVectorSearch(
        const std::shared_ptr<VectorSearch>& vector_search) override {
        return Status::Invalid("FakeSortedFileGlobalIndexReader does not support vector search");
    }

    Result<std::shared_ptr<ScoredGlobalIndexResult>> VisitFullTextSearch(
        const std::shared_ptr<FullTextSearch>& full_text_search) override {
        return Status::Invalid("FakeSortedFileGlobalIndexReader does not support full text search");
    }

    std::string GetIndexType() const override {
        return "fake-sorted";
    }

 protected:
    Result<std::shared_ptr<GlobalIndexReader>> OpenReader(const GlobalIndexIOMeta& meta) override {
        auto iterator = readers_.find(meta.file_path);
        if (iterator == readers_.end()) {
            return Status::Invalid("Unknown fake index file " + meta.file_path);
        }
        return iterator->second;
    }

 private:
    std::map<std::string, std::shared_ptr<GlobalIndexReader>> readers_;
};

// Runs the first task immediately and defers the rest to verify draining on exceptional exits.
class DeferAfterFirstExecutor : public Executor {
 public:
    explicit DeferAfterFirstExecutor(bool reject_third = false) : reject_third_(reject_third) {}

    void Add(std::function<void()> func) override {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++submission_count_;
            if (reject_third_ && submission_count_ == 3) {
                last_submission_.set_value();
                throw std::runtime_error("submission exception");
            }
            if (!reject_third_ && submission_count_ == 2) {
                last_submission_.set_value();
            }
            if (submission_count_ != 1 && !released_) {
                pending_tasks_.push(std::move(func));
                return;
            }
        }
        func();
    }

    void ShutdownNow() override {
        std::lock_guard<std::mutex> lock(mutex_);
        std::queue<std::function<void()>> empty;
        pending_tasks_.swap(empty);
    }

    uint32_t GetThreadNum() const override {
        return 1;
    }

    uint32_t SubmissionCount() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return submission_count_;
    }

    bool WaitUntilLastSubmission() {
        return last_submission_.get_future().wait_for(std::chrono::seconds(5)) ==
               std::future_status::ready;
    }

    void RunPendingTasks() {
        std::queue<std::function<void()>> tasks;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            released_ = true;
            tasks.swap(pending_tasks_);
        }
        while (!tasks.empty()) {
            std::function<void()> task = std::move(tasks.front());
            tasks.pop();
            task();
        }
    }

 private:
    bool reject_third_;
    bool released_ = false;
    mutable std::mutex mutex_;
    uint32_t submission_count_ = 0;
    std::promise<void> last_submission_;
    std::queue<std::function<void()>> pending_tasks_;
};

class UnionGlobalIndexReaderTest : public ::testing::Test {
 public:
    static void CheckResult(const std::shared_ptr<GlobalIndexResult>& result,
                            const std::vector<int64_t>& expected) {
        ASSERT_TRUE(result);
        auto typed_result = std::dynamic_pointer_cast<BitmapGlobalIndexResult>(result);
        ASSERT_TRUE(typed_result);
        ASSERT_OK_AND_ASSIGN(const RoaringBitmap64* bitmap, typed_result->GetBitmap());
        ASSERT_TRUE(bitmap);
        ASSERT_EQ(*bitmap, RoaringBitmap64::From(expected))
            << "result=" << bitmap->ToString()
            << ", expected=" << RoaringBitmap64::From(expected).ToString();
    }

    static void CheckScoredResult(const std::shared_ptr<ScoredGlobalIndexResult>& result,
                                  const std::vector<int64_t>& expected_row_ids,
                                  const std::vector<float>& expected_scores) {
        ASSERT_TRUE(result);
        auto typed_result = std::dynamic_pointer_cast<BitmapScoredGlobalIndexResult>(result);
        ASSERT_TRUE(typed_result);
        ASSERT_OK_AND_ASSIGN(const RoaringBitmap64* bitmap, typed_result->GetBitmap());
        ASSERT_TRUE(bitmap);
        ASSERT_EQ(*bitmap, RoaringBitmap64::From(expected_row_ids))
            << "result=" << bitmap->ToString()
            << ", expected=" << RoaringBitmap64::From(expected_row_ids).ToString();
        ASSERT_EQ(typed_result->GetScores(), expected_scores);
    }

    static std::shared_ptr<FullTextSearch> MakeFullTextSearch(int32_t limit) {
        return std::make_shared<FullTextSearch>("f0", R"({"match":{"query":"apple"}})", limit);
    }
};

TEST_F(UnionGlobalIndexReaderTest, TestSingleReaderUnion) {
    auto reader = std::make_shared<MockGlobalIndexReader>();
    reader->SetDefaultResult({1, 2, 3});
    auto executor = std::make_shared<DeferAfterFirstExecutor>();

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, executor);

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitIsNotNull());
    CheckResult(result, {1, 2, 3});
    ASSERT_EQ(reader->InvocationCount(), 1);
    ASSERT_EQ(executor->SubmissionCount(), 0);
}

TEST_F(UnionGlobalIndexReaderTest, TestMultipleReadersUnionSequential) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    auto reader3 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetDefaultResult({1, 2});
    reader2->SetDefaultResult({3, 4});
    reader3->SetDefaultResult({5});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2, reader3};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitIsNotNull());
    // {1,2} OR {3,4} OR {5} -> {1,2,3,4,5}
    CheckResult(result, {1, 2, 3, 4, 5});
    ASSERT_EQ(reader1->InvocationCount(), 1);
    ASSERT_EQ(reader2->InvocationCount(), 1);
    ASSERT_EQ(reader3->InvocationCount(), 1);
}

TEST_F(UnionGlobalIndexReaderTest, TestMultipleReadersUnionOverlappingIds) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetDefaultResult({1, 2, 3});
    reader2->SetDefaultResult({2, 3, 4});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitIsNotNull());
    // {1,2,3} OR {2,3,4} -> {1,2,3,4}
    CheckResult(result, {1, 2, 3, 4});
}

TEST_F(UnionGlobalIndexReaderTest, TestMultipleReadersUnionWithExecutor) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    auto reader3 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetDefaultResult({10});
    reader2->SetDefaultResult({20});
    reader3->SetDefaultResult({30});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2, reader3};
    std::shared_ptr<Executor> executor = CreateDefaultExecutor();
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, executor);

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitIsNotNull());
    CheckResult(result, {10, 20, 30});
    ASSERT_EQ(reader1->InvocationCount(), 1);
    ASSERT_EQ(reader2->InvocationCount(), 1);
    ASSERT_EQ(reader3->InvocationCount(), 1);
}

TEST_F(UnionGlobalIndexReaderTest, TestEmptyReaderList) {
    std::vector<std::shared_ptr<GlobalIndexReader>> readers;
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    // No readers means no results to merge -> nullptr
    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitIsNotNull());
    ASSERT_FALSE(result);
}

TEST_F(UnionGlobalIndexReaderTest, TestAllReadersReturnNullptr) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetReturnNullptr();
    reader2->SetReturnNullptr();

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitIsNotNull());
    // All readers return nullptr -> merged result is nullptr
    ASSERT_FALSE(result);
}

TEST_F(UnionGlobalIndexReaderTest, TestPartialReadersReturnNullptr) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    auto reader3 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetReturnNullptr();
    reader2->SetDefaultResult({1, 2});
    reader3->SetReturnNullptr();

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2, reader3};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitIsNotNull());
    // A missing result from any reader makes the whole union unsupported.
    ASSERT_FALSE(result);
}

TEST_F(UnionGlobalIndexReaderTest, TestPartialReadersReturnNullptrWithExecutor) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetDefaultResult({1, 2});
    reader2->SetReturnNullptr();

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, CreateDefaultExecutor());

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitIsNotNull());
    ASSERT_FALSE(result);
    ASSERT_EQ(reader1->InvocationCount(), 1);
    ASSERT_EQ(reader2->InvocationCount(), 1);
}

TEST_F(UnionGlobalIndexReaderTest, TestSortedFileSelectedFilesSkipNullptr) {
    auto unsupported_reader = std::make_shared<MockGlobalIndexReader>();
    auto supported_reader = std::make_shared<MockGlobalIndexReader>();
    unsupported_reader->SetReturnNullptr();
    supported_reader->SetDefaultResult({1, 2});
    std::map<std::string, std::shared_ptr<GlobalIndexReader>> readers = {
        {"unsupported", unsupported_reader}, {"supported", supported_reader}};
    FakeSortedFileGlobalIndexReader sorted_reader(std::move(readers), CreateDefaultExecutor());
    std::vector<GlobalIndexIOMeta> files = {
        GlobalIndexIOMeta("unsupported", /*file_size=*/1, /*row_count=*/0,
                          /*metadata=*/nullptr),
        GlobalIndexIOMeta("supported", /*file_size=*/1, /*row_count=*/0,
                          /*metadata=*/nullptr)};

    ASSERT_OK_AND_ASSIGN(auto result, sorted_reader.VisitSelectedFilesForTest(files));
    CheckResult(result, {1, 2});
    ASSERT_EQ(unsupported_reader->InvocationCount(), 1);
    ASSERT_EQ(supported_reader->InvocationCount(), 1);
}

TEST_F(UnionGlobalIndexReaderTest, TestErrorPropagationSequential) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetDefaultResult({1, 2});
    reader2->SetReturnError("Unknown error for reader2");

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_NOK_WITH_MSG(union_reader.VisitIsNotNull(), "Unknown error for reader2");
}

TEST_F(UnionGlobalIndexReaderTest, TestErrorPropagationWithExecutor) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetDefaultResult({1});
    reader2->SetReturnError("Unknown error for reader2");

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    std::shared_ptr<Executor> executor = CreateDefaultExecutor();
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, executor);

    ASSERT_NOK_WITH_MSG(union_reader.VisitIsNotNull(), "Unknown error for reader2");
}

TEST_F(UnionGlobalIndexReaderTest, TestDrainsAcceptedTasksBeforeExceptionEscapes) {
    for (bool reject_submission : {false, true}) {
        SCOPED_TRACE(reject_submission);
        auto throwing_reader = std::make_shared<MockGlobalIndexReader>();
        auto deferred_reader = std::make_shared<MockGlobalIndexReader>();
        throwing_reader->SetThrowException("reader exception");
        deferred_reader->SetDefaultResult({2});

        std::vector<std::shared_ptr<GlobalIndexReader>> readers = {throwing_reader,
                                                                   deferred_reader};
        if (reject_submission) {
            readers.push_back(std::make_shared<MockGlobalIndexReader>());
        }
        auto executor = std::make_shared<DeferAfterFirstExecutor>(reject_submission);
        UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                            /*search_ranges=*/{}, executor);
        auto query = std::async(std::launch::async, [&union_reader]() -> std::string {
            try {
                [[maybe_unused]] auto result = union_reader.VisitIsNotNull();
            } catch (const std::runtime_error& error) {
                return error.what();
            }
            return "";
        });
        const bool submitted = executor->WaitUntilLastSubmission();
        const std::future_status status = query.wait_for(std::chrono::milliseconds(100));
        // Release pending work before assertions so failures do not leave the query blocked.
        executor->RunPendingTasks();
        const std::string error = query.get();

        ASSERT_TRUE(submitted);
        ASSERT_EQ(status, std::future_status::timeout);
        ASSERT_EQ(error, reject_submission ? "submission exception" : "reader exception");
        ASSERT_EQ(deferred_reader->InvocationCount(), 1);
    }
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitEqualUnion) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetDefaultResult({1});
    reader2->SetDefaultResult({2});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    Literal literal_42(42);
    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitEqual(literal_42));
    CheckResult(result, {1, 2});
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitNotEqualUnion) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetDefaultResult({1});
    reader2->SetDefaultResult({2});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    Literal literal_42(42);
    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitNotEqual(literal_42));
    CheckResult(result, {1, 2});
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitRangeQueriesUnion) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetDefaultResult({1});
    reader2->SetDefaultResult({2});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    Literal literal_5(5);
    ASSERT_OK_AND_ASSIGN(auto lt, union_reader.VisitLessThan(literal_5));
    CheckResult(lt, {1, 2});
    ASSERT_OK_AND_ASSIGN(auto le, union_reader.VisitLessOrEqual(literal_5));
    CheckResult(le, {1, 2});
    ASSERT_OK_AND_ASSIGN(auto gt, union_reader.VisitGreaterThan(literal_5));
    CheckResult(gt, {1, 2});
    ASSERT_OK_AND_ASSIGN(auto ge, union_reader.VisitGreaterOrEqual(literal_5));
    CheckResult(ge, {1, 2});
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitInUnion) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetDefaultResult({1, 3});
    reader2->SetDefaultResult({2, 4});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    std::vector<Literal> literals = {Literal(10), Literal(20)};
    ASSERT_OK_AND_ASSIGN(auto in_result, union_reader.VisitIn(literals));
    CheckResult(in_result, {1, 2, 3, 4});

    ASSERT_OK_AND_ASSIGN(auto not_in_result, union_reader.VisitNotIn(literals));
    CheckResult(not_in_result, {1, 2, 3, 4});
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitStringQueriesUnion) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetDefaultResult({1});
    reader2->SetDefaultResult({2});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    Literal literal_str(FieldType::STRING, "abc", 3);
    ASSERT_OK_AND_ASSIGN(auto starts, union_reader.VisitStartsWith(literal_str));
    CheckResult(starts, {1, 2});
    ASSERT_OK_AND_ASSIGN(auto ends, union_reader.VisitEndsWith(literal_str));
    CheckResult(ends, {1, 2});
    ASSERT_OK_AND_ASSIGN(auto contains, union_reader.VisitContains(literal_str));
    CheckResult(contains, {1, 2});
    ASSERT_OK_AND_ASSIGN(auto like, union_reader.VisitLike(literal_str));
    CheckResult(like, {1, 2});
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitIsNullUnion) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetDefaultResult({100, 200});
    reader2->SetDefaultResult({300});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitIsNull());
    CheckResult(result, {100, 200, 300});
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitFullTextSearchUnion) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    auto reader3 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetScoredResult({1, 5}, {0.9f, 0.5f});
    reader3->SetScoredResult({2, 6}, {0.8f, 0.6f});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2, reader3};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitFullTextSearch(MakeFullTextSearch(10)));
    CheckScoredResult(result, {1, 2, 5, 6}, {0.9f, 0.8f, 0.5f, 0.6f});
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitFullTextSearchKeepsTopKAcrossReaders) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetScoredResult({100, 110, 120}, {0.9f, 0.5f, 0.1f});
    reader2->SetScoredResult({0, 10, 20}, {0.5f, 0.8f, 0.3f});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    std::shared_ptr<Executor> executor = CreateDefaultExecutor();
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, executor);

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitFullTextSearch(MakeFullTextSearch(3)));
    CheckScoredResult(result, {0, 10, 100}, {0.5f, 0.8f, 0.9f});
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitFullTextSearchDuplicateRowIdKeepsFirstScore) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetScoredResult({1, 2}, {0.6f, 0.3f});
    reader2->SetScoredResult({2, 3}, {0.9f, 0.5f});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    std::shared_ptr<Executor> executor = CreateDefaultExecutor();
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, executor);

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitFullTextSearch(MakeFullTextSearch(10)));
    CheckScoredResult(result, {1, 2, 3}, {0.6f, 0.3f, 0.5f});
    ASSERT_OK_AND_ASSIGN(result, union_reader.VisitFullTextSearch(MakeFullTextSearch(2)));
    CheckScoredResult(result, {1, 3}, {0.6f, 0.5f});
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitFullTextSearchOrdersSpecialScores) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetScoredResult({1, 2, 3}, {-0.0f, std::numeric_limits<float>::quiet_NaN(), 1.0f});
    reader2->SetScoredResult({4, 5}, {0.0f, std::numeric_limits<float>::infinity()});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    std::vector<std::pair<int32_t, std::vector<int64_t>>> limit_and_row_ids = {
        {1, {2}}, {2, {2, 5}}, {3, {2, 3, 5}}, {4, {2, 3, 4, 5}}};
    for (const auto& [limit, expected_row_ids] : limit_and_row_ids) {
        ASSERT_OK_AND_ASSIGN(auto result,
                             union_reader.VisitFullTextSearch(MakeFullTextSearch(limit)));
        auto typed_result = std::dynamic_pointer_cast<BitmapScoredGlobalIndexResult>(result);
        ASSERT_TRUE(typed_result);
        ASSERT_OK_AND_ASSIGN(const RoaringBitmap64* bitmap, typed_result->GetBitmap());
        ASSERT_EQ(*bitmap, RoaringBitmap64::From(expected_row_ids)) << "limit=" << limit;
    }
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitFullTextSearchAllNullptr) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitFullTextSearch(MakeFullTextSearch(10)));
    ASSERT_FALSE(result);
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitFullTextSearchErrors) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetScoredResult({1}, {0.9f});
    reader2->SetReturnError("full-text search failure");

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_NOK_WITH_MSG(union_reader.VisitFullTextSearch(nullptr), "null FullTextSearch pointer");
    ASSERT_NOK_WITH_MSG(union_reader.VisitFullTextSearch(MakeFullTextSearch(0)),
                        "full-text search requires a positive limit");
    ASSERT_NOK_WITH_MSG(union_reader.VisitFullTextSearch(MakeFullTextSearch(-1)),
                        "full-text search requires a positive limit");
    ASSERT_EQ(reader1->InvocationCount(), 0);
    ASSERT_EQ(reader2->InvocationCount(), 0);
    ASSERT_NOK_WITH_MSG(union_reader.VisitFullTextSearch(MakeFullTextSearch(10)),
                        "full-text search failure");
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitFullTextSearchWithinSearchRanges) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    auto reader3 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetScoredResult({0, 1, 2}, {0.2f, 0.5f, 0.9f});
    reader2->SetScoredResult({1}, {1.0f});
    reader3->SetScoredResult({3}, {0.7f});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2, reader3};
    std::shared_ptr<Executor> executor = CreateDefaultExecutor();
    UnionGlobalIndexReader union_reader(std::move(readers),
                                        /*row_ranges=*/{Range(0, 2), Range(1, 1), Range(1, 3)},
                                        /*search_ranges=*/{Range(0, 2), std::nullopt, Range(3, 3)},
                                        executor);

    auto search = MakeFullTextSearch(2);
    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitFullTextSearch(search));
    CheckScoredResult(result, {2, 3}, {0.9f, 0.7f});
    ASSERT_EQ(reader1->CapturedFullTextSearch(), search);
    ASSERT_EQ(reader2->InvocationCount(), 0);
    ASSERT_EQ(reader3->CapturedFullTextSearch()->include_row_ids, RoaringBitmap64::From({3l}));

    constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
    search->include_row_ids = RoaringBitmap64::From({1, 2, 3, 5, kMax});
    ASSERT_OK(union_reader.VisitFullTextSearch(search));
    ASSERT_EQ(reader1->CapturedFullTextSearch(), search);
    ASSERT_EQ(reader2->InvocationCount(), 0);
    ASSERT_EQ(reader3->CapturedFullTextSearch()->include_row_ids, RoaringBitmap64::From({3l}));
    ASSERT_EQ(search->include_row_ids, RoaringBitmap64::From({1, 2, 3, 5, kMax}));

    search->include_row_ids = RoaringBitmap64::From({5});
    ASSERT_OK_AND_ASSIGN(result, union_reader.VisitFullTextSearch(search));
    CheckScoredResult(result, {}, {});
    ASSERT_EQ(reader1->InvocationCount(), 2);
    ASSERT_EQ(reader2->InvocationCount(), 0);
    ASSERT_EQ(reader3->InvocationCount(), 2);
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitFullTextSearchSparseIncludeInLargeRanges) {
    constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(
        std::move(readers), /*row_ranges=*/{Range(0, kMax / 2), Range(10, kMax)},
        /*search_ranges=*/{Range(0, kMax / 2), Range(kMax / 2 + 1, kMax)}, /*executor=*/nullptr);

    auto search = MakeFullTextSearch(10);
    search->include_row_ids = RoaringBitmap64();
    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitFullTextSearch(search));
    CheckScoredResult(result, {}, {});
    ASSERT_EQ(reader1->InvocationCount(), 0);
    ASSERT_EQ(reader2->InvocationCount(), 0);

    search->include_row_ids = RoaringBitmap64::From({20, kMax / 2 + 1, kMax});
    ASSERT_OK(union_reader.VisitFullTextSearch(search));
    ASSERT_EQ(reader1->CapturedFullTextSearch(), search);
    ASSERT_EQ(reader2->CapturedFullTextSearch()->include_row_ids,
              RoaringBitmap64::From({kMax / 2 + 1, kMax}));

    search->include_row_ids = RoaringBitmap64::From({20l});
    ASSERT_OK(union_reader.VisitFullTextSearch(search));
    ASSERT_EQ(reader1->InvocationCount(), 2);
    ASSERT_EQ(reader2->InvocationCount(), 1);
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitFullTextSearchOverlappingRangesThroughOffsetReaders) {
    constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
    const int64_t to = int64_t{1} << 32;
    std::vector<std::shared_ptr<MockGlobalIndexReader>> wrapped_readers;
    std::vector<std::shared_ptr<GlobalIndexReader>> readers;
    std::vector<Range> row_ranges = {Range(0, 99), Range(50, to), Range(kMax - 9, kMax - 3),
                                     Range(kMax - 5, kMax)};
    std::vector<std::optional<Range>> search_ranges = {
        Range(0, 99), Range(100, to), Range(kMax - 9, kMax - 3), Range(kMax - 2, kMax)};
    for (const Range& row_range : row_ranges) {
        wrapped_readers.push_back(std::make_shared<MockGlobalIndexReader>());
        readers.push_back(std::make_shared<OffsetGlobalIndexReader>(wrapped_readers.back(),
                                                                    row_range.from, row_range.to));
    }
    UnionGlobalIndexReader union_reader(std::move(readers), std::move(row_ranges),
                                        std::move(search_ranges), /*executor=*/nullptr);

    auto search = MakeFullTextSearch(1);
    ASSERT_OK(union_reader.VisitFullTextSearch(search));
    ASSERT_EQ(wrapped_readers[0]->CapturedFullTextSearch(), search);
    RoaringBitmap64 local_row_ids;
    local_row_ids.AddRange(50, to - 49);
    ASSERT_EQ(wrapped_readers[1]->CapturedFullTextSearch()->include_row_ids, local_row_ids);
    ASSERT_EQ(wrapped_readers[2]->CapturedFullTextSearch(), search);
    ASSERT_EQ(wrapped_readers[3]->CapturedFullTextSearch()->include_row_ids,
              RoaringBitmap64::From({3l, 4l, 5l}));

    RoaringBitmap64 include_row_ids;
    include_row_ids.AddRange(0, to + 1);
    search->include_row_ids = include_row_ids;
    ASSERT_OK(union_reader.VisitFullTextSearch(search));
    ASSERT_EQ(wrapped_readers[1]->CapturedFullTextSearch()->include_row_ids, local_row_ids);
    ASSERT_EQ(wrapped_readers[2]->InvocationCount(), 1);
    ASSERT_EQ(wrapped_readers[3]->InvocationCount(), 1);
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitVectorSearchAllNullptr) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    // Neither reader has SetScoredResult -> VisitVectorSearch returns nullptr
    reader1->SetDefaultResult({1});
    reader2->SetDefaultResult({2});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitVectorSearch(nullptr));
    ASSERT_FALSE(result);
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitVectorSearchSingleReader) {
    auto reader = std::make_shared<MockGlobalIndexReader>();
    reader->SetScoredResult({1, 3, 5}, {0.9f, 0.7f, 0.5f});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitVectorSearch(nullptr));
    CheckScoredResult(result, {1, 3, 5}, {0.9f, 0.7f, 0.5f});
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitVectorSearchMultipleReadersUnion) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetScoredResult({1, 3}, {0.9f, 0.7f});
    reader2->SetScoredResult({2, 4}, {0.8f, 0.6f});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitVectorSearch(nullptr));
    // {1,3} OR {2,4} -> {1,2,3,4}, scores merged in row id order
    CheckScoredResult(result, {1, 2, 3, 4}, {0.9f, 0.8f, 0.7f, 0.6f});
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitVectorSearchPartialNullptr) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    auto reader3 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetScoredResult({1, 2}, {0.9f, 0.8f});
    // reader2 has no scored result -> returns nullptr
    reader2->SetDefaultResult({10});
    reader3->SetScoredResult({5, 6}, {0.5f, 0.4f});

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2, reader3};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_OK_AND_ASSIGN(auto result, union_reader.VisitVectorSearch(nullptr));
    // reader2 nullptr is skipped, {1,2} OR {5,6} -> {1,2,5,6}
    CheckScoredResult(result, {1, 2, 5, 6}, {0.9f, 0.8f, 0.5f, 0.4f});
}

TEST_F(UnionGlobalIndexReaderTest, TestVisitVectorSearchErrorPropagation) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader1->SetScoredResult({1}, {0.9f});
    reader2->SetReturnError("vector search failure");

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_NOK_WITH_MSG(union_reader.VisitVectorSearch(nullptr), "vector search failure");
}

TEST_F(UnionGlobalIndexReaderTest, TestIsThreadSafeReturnsTrueWhenAllReadersAreSafe) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_TRUE(union_reader.IsThreadSafe());
}

TEST_F(UnionGlobalIndexReaderTest, TestIsThreadSafeReturnsFalseWhenAnyReaderIsNotSafe) {
    auto reader1 = std::make_shared<MockGlobalIndexReader>();
    auto reader2 = std::make_shared<MockGlobalIndexReader>();
    reader2->SetThreadSafe(false);

    std::vector<std::shared_ptr<GlobalIndexReader>> readers = {reader1, reader2};
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_FALSE(union_reader.IsThreadSafe());
}

TEST_F(UnionGlobalIndexReaderTest, TestGetIndexTypeReturnsUnion) {
    std::vector<std::shared_ptr<GlobalIndexReader>> readers;
    UnionGlobalIndexReader union_reader(std::move(readers), /*row_ranges=*/{},
                                        /*search_ranges=*/{}, nullptr);

    ASSERT_EQ(union_reader.GetIndexType(), "union");
}

TEST_F(UnionGlobalIndexReaderTest, TestEvaluateReadersAndErrorWrapper) {
    auto exact_reader = std::make_shared<MockGlobalIndexReader>();
    exact_reader->SetDefaultResult({1});
    exact_reader->SetExact(true);
    auto exact_reader_2 = std::make_shared<MockGlobalIndexReader>();
    exact_reader_2->SetDefaultResult({3});
    exact_reader_2->SetExact(true);
    auto inexact_reader = std::make_shared<MockGlobalIndexReader>();
    inexact_reader->SetDefaultResult({7});
    inexact_reader->SetExact(false);
    auto inner = std::make_shared<UnionGlobalIndexReader>(
        std::vector<std::shared_ptr<GlobalIndexReader>>{exact_reader, exact_reader_2},
        std::vector<Range>{Range(0, 2), Range(3, 4)},
        std::vector<std::optional<Range>>{Range(0, 2), Range(3, 4)}, nullptr);
    UnionGlobalIndexReader outer(
        std::vector<std::shared_ptr<GlobalIndexReader>>{inner, inexact_reader},
        std::vector<Range>{Range(0, 4), Range(5, 9)},
        std::vector<std::optional<Range>>{Range(0, 4), Range(5, 9)}, nullptr);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> inner_visit,
                         inner->VisitEqual(Literal(1)));
    ASSERT_TRUE(inner_visit->IsExact());
    CheckResult(inner_visit, {1, 3});
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<GlobalIndexResult> outer_visit,
                         outer.VisitEqual(Literal(1)));
    ASSERT_FALSE(outer_visit->IsExact());
    CheckResult(outer_visit, {1, 3, 7});

    auto visit_eq = [](const std::shared_ptr<GlobalIndexReader>& reader) {
        return reader->VisitEqual(Literal(1));
    };
    ASSERT_OK_AND_ASSIGN(std::optional<std::vector<std::shared_ptr<GlobalIndexResult>>> evals,
                         outer.EvaluateReaders(visit_eq));
    ASSERT_TRUE(evals);
    ASSERT_EQ(evals->size(), 2u);
    ASSERT_TRUE((*evals)[0]->IsExact());
    CheckResult((*evals)[0], {1, 3});
    ASSERT_FALSE((*evals)[1]->IsExact());
    CheckResult((*evals)[1], {7});

    auto declining_reader = std::make_shared<MockGlobalIndexReader>();
    declining_reader->SetReturnNullptr();
    UnionGlobalIndexReader declining_outer(
        std::vector<std::shared_ptr<GlobalIndexReader>>{inner, declining_reader},
        std::vector<Range>{Range(0, 4), Range(5, 9)},
        std::vector<std::optional<Range>>{Range(0, 4), Range(5, 9)}, nullptr);
    ASSERT_OK_AND_ASSIGN(evals, declining_outer.EvaluateReaders(visit_eq));
    ASSERT_FALSE(evals);

    inexact_reader->SetReturnError("corrupt btree");
    outer.SetErrorWrapper([](const Status& status, const Range& range) {
        return status.WithMessage(
            fmt::format("shard [{}, {}]: {}", range.from, range.to, status.message()));
    });
    ASSERT_NOK_WITH_MSG(outer.VisitEqual(Literal(1)), "shard [5, 9]: corrupt btree");
    ASSERT_NOK_WITH_MSG(outer.EvaluateReaders(visit_eq), "shard [5, 9]: corrupt btree");

    class TestDetail : public StatusDetail {
     public:
        const char* type_id() const override {
            return "union-test-detail";
        }
        std::string ToString() const override {
            return "disk-timeout";
        }
    };
    auto detail = std::make_shared<TestDetail>();
    class LazyFailingReader : public MockGlobalIndexReader {
     public:
        explicit LazyFailingReader(std::shared_ptr<StatusDetail> detail)
            : detail_(std::move(detail)) {}
        Result<std::shared_ptr<GlobalIndexResult>> VisitEqual(const Literal&) override {
            return BitmapGlobalIndexResult::Create([detail = detail_]() -> Result<RoaringBitmap64> {
                return Status::IOError("lazy io fail").WithDetail(detail);
            });
        }

     private:
        std::shared_ptr<StatusDetail> detail_;
    };
    UnionGlobalIndexReader lazy_outer(
        std::vector<std::shared_ptr<GlobalIndexReader>>{
            exact_reader, std::make_shared<LazyFailingReader>(detail)},
        std::vector<Range>{Range(0, 4), Range(10, 14)},
        std::vector<std::optional<Range>>{Range(0, 4), Range(10, 14)}, nullptr);
    lazy_outer.SetErrorWrapper([](const Status& status, const Range& range) {
        return status.WithMessage(
            fmt::format("shard [{}, {}]: {}", range.from, range.to, status.message()));
    });
    Result<std::shared_ptr<GlobalIndexResult>> lazy_visit = lazy_outer.VisitEqual(Literal(1));
    ASSERT_NOK_WITH_MSG(lazy_visit, "shard [10, 14]: lazy io fail");
    ASSERT_TRUE(lazy_visit.status().detail());
    ASSERT_EQ(*lazy_visit.status().detail(), *detail);
    Result<std::optional<std::vector<std::shared_ptr<GlobalIndexResult>>>> lazy_eval =
        lazy_outer.EvaluateReaders(visit_eq);
    ASSERT_NOK_WITH_MSG(lazy_eval, "shard [10, 14]: lazy io fail");
    ASSERT_TRUE(lazy_eval.status().detail());
    ASSERT_EQ(*lazy_eval.status().detail(), *detail);

    std::vector<std::shared_ptr<Executor>> executors = {nullptr, CreateDefaultExecutor()};
    for (const std::shared_ptr<Executor>& executor : executors) {
        for (bool declining_first : {true, false}) {
            std::vector<std::shared_ptr<GlobalIndexReader>> eager_readers =
                declining_first ? std::vector<std::shared_ptr<GlobalIndexReader>>{declining_reader,
                                                                                  inexact_reader}
                                : std::vector<std::shared_ptr<GlobalIndexReader>>{inexact_reader,
                                                                                  declining_reader};
            std::vector<Range> ranges = declining_first
                                            ? std::vector<Range>{Range(0, 4), Range(5, 9)}
                                            : std::vector<Range>{Range(5, 9), Range(0, 4)};
            std::vector<std::optional<Range>> search_ranges = {ranges[0], ranges[1]};
            UnionGlobalIndexReader eager_union(std::move(eager_readers), std::move(ranges),
                                               std::move(search_ranges), executor);
            eager_union.SetErrorWrapper([](const Status& status, const Range& range) {
                return status.WithMessage(
                    fmt::format("shard [{}, {}]: {}", range.from, range.to, status.message()));
            });
            ASSERT_NOK_WITH_MSG(eager_union.VisitEqual(Literal(1)), "shard [5, 9]: corrupt btree");
            ASSERT_NOK_WITH_MSG(eager_union.EvaluateReaders(visit_eq),
                                "shard [5, 9]: corrupt btree");

            for (bool with_wrapper : {false, true}) {
                auto lazy_reader = std::make_shared<LazyFailingReader>(detail);
                std::vector<std::shared_ptr<GlobalIndexReader>> lazy_readers =
                    declining_first
                        ? std::vector<std::shared_ptr<GlobalIndexReader>>{declining_reader,
                                                                          lazy_reader}
                        : std::vector<std::shared_ptr<GlobalIndexReader>>{lazy_reader,
                                                                          declining_reader};
                std::vector<Range> lazy_ranges =
                    declining_first ? std::vector<Range>{Range(0, 4), Range(10, 14)}
                                    : std::vector<Range>{Range(10, 14), Range(0, 4)};
                std::vector<std::optional<Range>> lazy_search_ranges = {lazy_ranges[0],
                                                                        lazy_ranges[1]};
                UnionGlobalIndexReader lazy_union(std::move(lazy_readers), std::move(lazy_ranges),
                                                  std::move(lazy_search_ranges), executor);
                std::string expected_msg = "lazy io fail";
                if (with_wrapper) {
                    lazy_union.SetErrorWrapper([](const Status& status, const Range& range) {
                        return status.WithMessage(fmt::format("shard [{}, {}]: {}", range.from,
                                                              range.to, status.message()));
                    });
                    expected_msg = "shard [10, 14]: lazy io fail";
                }
                Result<std::shared_ptr<GlobalIndexResult>> lazy_union_visit =
                    lazy_union.VisitEqual(Literal(1));
                ASSERT_NOK_WITH_MSG(lazy_union_visit, expected_msg);
                ASSERT_TRUE(lazy_union_visit.status().detail());
                ASSERT_EQ(*lazy_union_visit.status().detail(), *detail);
                Result<std::optional<std::vector<std::shared_ptr<GlobalIndexResult>>>>
                    lazy_union_eval = lazy_union.EvaluateReaders(visit_eq);
                ASSERT_NOK_WITH_MSG(lazy_union_eval, expected_msg);
                ASSERT_TRUE(lazy_union_eval.status().detail());
                ASSERT_EQ(*lazy_union_eval.status().detail(), *detail);
            }
        }
    }
}

}  // namespace paimon::test
