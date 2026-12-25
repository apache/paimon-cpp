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

#include "paimon/core/realtime/arrow_realtime_store.h"

#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "arrow/ipc/json_simple.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/geospatial_type.h"
#include "paimon/common/utils/arrow/mem_utils.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/core/realtime/realtime_offset_batch_reader.h"
#include "paimon/defs.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/realtime/arrow_realtime_store_factory.h"
#include "paimon/record_batch.h"
#include "paimon/testing/utils/read_result_collector.h"
#include "paimon/testing/utils/test_helper.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/utils/roaring_bitmap64.h"

namespace paimon::test {
namespace {

class ForeignSegment : public RealtimeSegmentHandle {
 public:
    OffsetRange GetOffsetRange() const override {
        return OffsetRange(0, 1);
    }

    int64_t GetRowCount() const override {
        return 1;
    }
};

class ForeignReadView : public RealtimeReadView {
 public:
    std::optional<OffsetRange> GetOffsetRange() const override {
        return OffsetRange(0, 1);
    }
};

class ArrowRealtimeStoreTest : public testing::Test {
 public:
    void SetUp() override {
        schema_ = arrow::schema({
            DataField::ConvertDataFieldToArrowField(SpecialFields::RealtimeOffset()),
            arrow::field("id", arrow::int64()),
            arrow::field("value", arrow::utf8()),
        });
        pool_ = GetDefaultPool();
        arrow_pool_ = GetArrowPool(pool_);
        ASSERT_OK_AND_ASSIGN(store_, CreateStore(StatisticsMode::NONE));
    }

    Result<std::shared_ptr<ArrowRealtimeStore>> CreateStore(StatisticsMode statistics_mode) const {
        return ArrowRealtimeStore::Create(schema_, RealtimeStoreMode::APPEND_ONLY, statistics_mode,
                                          /*temp_directory=*/"",
                                          /*spill_file_system=*/nullptr,
                                          /*spill_compression=*/"zstd",
                                          /*spill_compression_level=*/1,
                                          /*index_options=*/{}, pool_, arrow_pool_);
    }

    std::unique_ptr<RecordBatch> MakeBatch(const std::string& json) const {
        std::shared_ptr<arrow::Array> array =
            arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema_->fields()), json)
                .ValueOrDie();
        ArrowArray c_array;
        EXPECT_TRUE(arrow::ExportArray(*array, &c_array).ok());
        return RecordBatchBuilder(&c_array).Finish().value();
    }

    std::unique_ptr<RecordBatch> MakeSlicedBatch(const std::string& json, int64_t offset,
                                                 int64_t length) const {
        std::shared_ptr<arrow::Array> array =
            arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema_->fields()), json)
                .ValueOrDie()
                ->Slice(offset, length);
        ArrowArray c_array;
        EXPECT_TRUE(arrow::ExportArray(*array, &c_array).ok());
        return RecordBatchBuilder(&c_array).Finish().value();
    }

    std::unique_ptr<ArrowSchema> MakeReadSchema(
        const std::shared_ptr<arrow::Schema>& schema) const {
        auto c_schema = std::make_unique<ArrowSchema>();
        EXPECT_TRUE(arrow::ExportSchema(*schema, c_schema.get()).ok());
        return c_schema;
    }

    std::vector<int64_t> ReadIds(const std::shared_ptr<arrow::ChunkedArray>& chunked_array) const {
        std::vector<int64_t> result;
        for (const std::shared_ptr<arrow::Array>& chunk : chunked_array->chunks()) {
            std::shared_ptr<arrow::StructArray> struct_array =
                checked_pointer_cast<arrow::StructArray>(chunk);
            std::shared_ptr<arrow::Int64Array> ids =
                checked_pointer_cast<arrow::Int64Array>(struct_array->GetFieldByName("id"));
            for (int64_t i = 0; i < ids->length(); ++i) {
                result.push_back(ids->Value(i));
            }
        }
        return result;
    }

 protected:
    std::shared_ptr<arrow::Schema> schema_;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
    std::shared_ptr<ArrowRealtimeStore> store_;
};

}  // namespace

TEST_F(ArrowRealtimeStoreTest, TestWriteValidationAndSeal) {
    std::optional<std::shared_ptr<RealtimeSegmentHandle>> empty_segment;
    ASSERT_OK_AND_ASSIGN(empty_segment, store_->SealForCommit());
    ASSERT_FALSE(empty_segment.has_value());

    ASSERT_NOK_WITH_MSG(store_->Write(RealtimeWriteBatch{nullptr, OffsetRange(0, 1)}),
                        "write batch is null");
    ASSERT_NOK_WITH_MSG(store_->Write(RealtimeWriteBatch{MakeBatch(R"([[0, 0, "a"], [1, 1, "b"]])"),
                                                         OffsetRange(0, 0)}),
                        "offset range is invalid");

    ASSERT_OK(store_->Write(
        RealtimeWriteBatch{MakeBatch(R"([[0, 0, "a"], [1, 1, "b"]])"), OffsetRange(0, 2)}));
    ASSERT_OK(store_->Write(
        RealtimeWriteBatch{MakeBatch(R"([[3, 3, "d"], [4, 4, "e"]])"), OffsetRange(3, 5)}));
    ASSERT_NOK_WITH_MSG(store_->Write(RealtimeWriteBatch{MakeBatch(R"([[4, 4, "e"], [5, 5, "f"]])"),
                                                         OffsetRange(4, 6)}),
                        "offset ranges must be ordered and non-overlapping");

    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<RealtimeSegmentHandle>> segment,
                         store_->SealForCommit());
    ASSERT_TRUE(segment.has_value());
    ASSERT_EQ(OffsetRange(0, 5), segment.value()->GetOffsetRange());
    ASSERT_EQ(4, segment.value()->GetRowCount());
    ASSERT_OK_AND_ASSIGN(empty_segment, store_->SealForCommit());
    ASSERT_FALSE(empty_segment.has_value());

    ASSERT_GT(store_->GetMemoryUsage(), 0);
}

TEST_F(ArrowRealtimeStoreTest, TestDataUsageTracksBuildingSealedAndReclaimedData) {
    RealtimeStoreDataUsage usage = store_->GetDataUsage();
    ASSERT_EQ(0, usage.building_memory_bytes);
    ASSERT_EQ(0, usage.sealed_memory_bytes);
    ASSERT_EQ(0, usage.building_row_count);
    ASSERT_EQ(0, usage.sealed_row_count);

    ASSERT_OK(store_->Write(
        RealtimeWriteBatch{MakeBatch(R"([[0, 0, "a"], [1, 1, "b"]])"), OffsetRange(0, 2)}));
    usage = store_->GetDataUsage();
    ASSERT_GT(usage.building_memory_bytes, 0);
    ASSERT_EQ(0, usage.sealed_memory_bytes);
    ASSERT_EQ(2, usage.building_row_count);
    ASSERT_EQ(0, usage.sealed_row_count);
    ASSERT_EQ(usage.building_memory_bytes, store_->GetMemoryUsage());
    const uint64_t first_segment_memory = usage.building_memory_bytes;

    std::optional<std::shared_ptr<RealtimeSegmentHandle>> segment;
    ASSERT_OK_AND_ASSIGN(segment, store_->SealForCommit());
    ASSERT_TRUE(segment.has_value());
    usage = store_->GetDataUsage();
    ASSERT_EQ(0, usage.building_memory_bytes);
    ASSERT_EQ(first_segment_memory, usage.sealed_memory_bytes);
    ASSERT_EQ(0, usage.building_row_count);
    ASSERT_EQ(2, usage.sealed_row_count);

    ASSERT_OK(store_->Write(RealtimeWriteBatch{MakeBatch(R"([[2, 2, "c"]])"), OffsetRange(2, 3)}));
    usage = store_->GetDataUsage();
    ASSERT_GT(usage.building_memory_bytes, 0);
    ASSERT_EQ(first_segment_memory, usage.sealed_memory_bytes);
    ASSERT_EQ(1, usage.building_row_count);
    ASSERT_EQ(2, usage.sealed_row_count);
    ASSERT_EQ(usage.building_memory_bytes + usage.sealed_memory_bytes, store_->GetMemoryUsage());

    ASSERT_OK(store_->AdvanceCommittedOffset(/*committed_end_offset=*/2));
    usage = store_->GetDataUsage();
    ASSERT_GT(usage.building_memory_bytes, 0);
    ASSERT_EQ(0, usage.sealed_memory_bytes);
    ASSERT_EQ(1, usage.building_row_count);
    ASSERT_EQ(0, usage.sealed_row_count);
    ASSERT_EQ(usage.building_memory_bytes, store_->GetMemoryUsage());
}

TEST_F(ArrowRealtimeStoreTest, TestQueryReaderClipsCommittedOffsetWithBitmap) {
    ASSERT_OK(store_->Write(RealtimeWriteBatch{
        MakeBatch(R"([[10, 10, "a"], [11, 11, "b"], [12, 12, "c"]])"), OffsetRange(10, 13)}));
    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<RealtimeSegmentHandle>> segment,
                         store_->SealForCommit());
    ASSERT_TRUE(segment.has_value());
    ASSERT_OK(store_->Write(
        RealtimeWriteBatch{MakeBatch(R"([[13, 13, "d"], [14, 14, "e"]])"), OffsetRange(13, 15)}));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> view, store_->AcquireReadView());
    ASSERT_EQ(std::optional<OffsetRange>(OffsetRange(10, 15)), view->GetOffsetRange());

    std::shared_ptr<arrow::Schema> read_schema = arrow::schema({
        DataField::ConvertDataFieldToArrowField(SpecialFields::RealtimeOffset()),
        arrow::field("value", arrow::utf8()),
    });
    {
        std::unique_ptr<ArrowSchema> c_schema = MakeReadSchema(read_schema);
        RealtimeQueryContext context{
            c_schema.get(),
            /*predicate=*/nullptr, OffsetRange(12, 15),          /*read_batch_size=*/1024,
            /*selection=*/nullptr, /*offset_deletions=*/nullptr, /*enable_index_pruning=*/true};
        ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> readers,
                             store_->CreateQueryReaders(view, context));
        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, readers[0]->NextBatch());
        arrow::Result<std::shared_ptr<arrow::Array>> import_result =
            arrow::ImportArray(batch.first.get(), batch.second.get());
        ASSERT_TRUE(import_result.ok());
        std::shared_ptr<arrow::Array> array = std::move(import_result).ValueOrDie();
        ASSERT_TRUE(array->type()->Equals(arrow::struct_(read_schema->fields())));
        ASSERT_EQ(1, array->length());
    }
    {
        std::unique_ptr<ArrowSchema> c_schema = MakeReadSchema(read_schema);
        RealtimeQueryContext context{
            c_schema.get(),
            /*predicate=*/nullptr, OffsetRange(12, 15),          /*read_batch_size=*/1024,
            /*selection=*/nullptr, /*offset_deletions=*/nullptr, /*enable_index_pruning=*/true};
        ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> readers,
                             store_->CreateQueryReaders(view, context));
        ASSERT_EQ(1, readers.size());
        readers[0] =
            std::make_unique<RealtimeOffsetBatchReader>(std::move(readers[0]), OffsetRange(12, 15),
                                                        /*keep_offset=*/false);

        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatchWithBitmap first,
                             readers[0]->NextBatchWithBitmap());
        ASSERT_FALSE(BatchReader::IsEofBatch(first));
        std::shared_ptr<arrow::Array> first_array =
            arrow::ImportArray(first.first.first.get(), first.first.second.get()).ValueOrDie();
        ASSERT_EQ(3, first_array->length());
        ASSERT_EQ(1, first.second.Cardinality());
        ASSERT_TRUE(first.second.Contains(2));

        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatchWithBitmap second,
                             readers[0]->NextBatchWithBitmap());
        ASSERT_FALSE(BatchReader::IsEofBatch(second));
        std::shared_ptr<arrow::Array> second_array =
            arrow::ImportArray(second.first.first.get(), second.first.second.get()).ValueOrDie();
        ASSERT_EQ(2, second_array->length());
        ASSERT_EQ(2, second.second.Cardinality());
        ASSERT_TRUE(second.second.Contains(0));
        ASSERT_TRUE(second.second.Contains(1));

        ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatchWithBitmap eof,
                             readers[0]->NextBatchWithBitmap());
        ASSERT_TRUE(BatchReader::IsEofBatch(eof));
    }

    std::unique_ptr<ArrowSchema> c_schema = MakeReadSchema(read_schema);
    RealtimeQueryContext context{c_schema.get(),
                                 /*predicate=*/nullptr,
                                 view->GetOffsetRange().value_or(OffsetRange(0, 0)),
                                 1024,
                                 /*selection=*/nullptr,
                                 /*offset_deletions=*/nullptr,
                                 /*enable_index_pruning=*/true};
    ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> readers,
                         store_->CreateQueryReaders(view, context));
    ASSERT_EQ(1, readers.size());
    readers[0] =
        std::make_unique<RealtimeOffsetBatchReader>(std::move(readers[0]), OffsetRange(15, 15),
                                                    /*keep_offset=*/false);
    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatchWithBitmap eof, readers[0]->NextBatchWithBitmap());
    ASSERT_TRUE(BatchReader::IsEofBatch(eof));
}

TEST_F(ArrowRealtimeStoreTest, TestCommitReaderPreservesSlicedBatch) {
    ASSERT_OK(store_->Write(RealtimeWriteBatch{
        MakeSlicedBatch(R"([[-1, 0, "a"], [0, 1, null], [1, 2, "c"]])", /*offset=*/1,
                        /*length=*/2),
        OffsetRange(0, 2)}));
    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<RealtimeSegmentHandle>> segment,
                         store_->SealForCommit());
    ASSERT_TRUE(segment.has_value());
    ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> readers,
                         store_->CreateCommitReaders(segment.value()));
    ASSERT_EQ(1, readers.size());

    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, readers[0]->NextBatch());
    ASSERT_FALSE(BatchReader::IsEofBatch(batch));
    readers.clear();
    arrow::Result<std::shared_ptr<arrow::Array>> import_result =
        arrow::ImportArray(batch.first.get(), batch.second.get());
    ASSERT_TRUE(import_result.ok()) << import_result.status().ToString();
    std::shared_ptr<arrow::Array> actual_array = std::move(import_result).ValueOrDie();
    std::shared_ptr<arrow::DataType> expected_type = arrow::struct_(schema_->fields());
    std::shared_ptr<arrow::Array> expected_array =
        arrow::ipc::internal::json::ArrayFromJSON(expected_type, R"([[0, 1, null], [1, 2, "c"]])")
            .ValueOrDie();
    ASSERT_TRUE(actual_array->Equals(*expected_array))
        << "expected: " << expected_array->ToString() << ", actual: " << actual_array->ToString();
}

TEST_F(ArrowRealtimeStoreTest, TestSealSpillsAndKeepsPinnedMemoryViewReadable) {
    std::unique_ptr<UniqueTestDirectory> temp_directory = UniqueTestDirectory::Create();
    ASSERT_NE(nullptr, temp_directory);
    ArrowRealtimeStoreFactory factory;
    std::unique_ptr<ArrowSchema> write_schema = MakeReadSchema(schema_);
    RealtimeStoreCreateRequest request{std::move(write_schema),
                                       {{Options::REALTIME_SPILL_ENABLED, "true"}},
                                       pool_,
                                       RealtimeStoreMode::APPEND_ONLY,
                                       StatisticsMode::NONE};
    request.temp_directory = temp_directory->Str();
    request.file_system = temp_directory->GetFileSystem();
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeStore> realtime_store,
                         factory.Create(std::move(request)));
    std::shared_ptr<ArrowRealtimeStore> store =
        std::dynamic_pointer_cast<ArrowRealtimeStore>(realtime_store);
    ASSERT_NE(nullptr, store);
    ASSERT_OK(store->Write(
        RealtimeWriteBatch{MakeBatch(R"([[0, 1, "a"], [1, 2, "b"]])"), OffsetRange(0, 2)}));
    ASSERT_OK(store->Write(RealtimeWriteBatch{MakeBatch(R"([[2, 3, "c"]])"), OffsetRange(2, 3)}));
    ASSERT_GT(store->GetMemoryUsage(), 0);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> pinned_view, store->AcquireReadView());

    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<RealtimeSegmentHandle>> segment,
                         store->SealForCommit());
    ASSERT_TRUE(segment.has_value());
    ASSERT_EQ(0, store->GetMemoryUsage());

    ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> commit_readers,
                         store->CreateCommitReaders(segment.value()));
    ASSERT_EQ(1, commit_readers.size());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> committed,
                         ReadResultCollector::CollectResult(std::move(commit_readers[0])));
    ASSERT_EQ(std::vector<int64_t>({1, 2, 3}), ReadIds(committed));

    std::unique_ptr<ArrowSchema> read_schema = MakeReadSchema(schema_);
    RealtimeQueryContext context{read_schema.get(),
                                 /*predicate=*/nullptr,
                                 pinned_view->GetOffsetRange().value_or(OffsetRange(0, 0)),
                                 /*read_batch_size=*/1,
                                 /*selection=*/nullptr,
                                 /*offset_deletions=*/nullptr,
                                 /*enable_index_pruning=*/true};
    ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> query_readers,
                         store->CreateQueryReaders(pinned_view, context));
    ASSERT_EQ(1, query_readers.size());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> pinned,
                         ReadResultCollector::CollectResult(std::move(query_readers[0])));
    ASSERT_EQ(std::vector<int64_t>({1, 2, 3}), ReadIds(pinned));
    ASSERT_EQ(3, pinned->num_chunks());
    for (const std::shared_ptr<arrow::Array>& chunk : pinned->chunks()) {
        ASSERT_EQ(1, chunk->length());
    }

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> spilled_view, store->AcquireReadView());
    std::unique_ptr<ArrowSchema> spilled_read_schema = MakeReadSchema(schema_);
    RealtimeQueryContext spilled_context{
        spilled_read_schema.get(),
        /*predicate=*/nullptr,        spilled_view->GetOffsetRange().value_or(OffsetRange(0, 0)),
        /*read_batch_size=*/1,        /*selection=*/nullptr,
        /*offset_deletions=*/nullptr, /*enable_index_pruning=*/true};
    ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> spilled_readers,
                         store->CreateQueryReaders(spilled_view, spilled_context));
    ASSERT_EQ(1, spilled_readers.size());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> spilled,
                         ReadResultCollector::CollectResult(std::move(spilled_readers[0])));
    ASSERT_EQ(std::vector<int64_t>({1, 2, 3}), ReadIds(spilled));
    ASSERT_EQ(3, spilled->num_chunks());
    for (const std::shared_ptr<arrow::Array>& chunk : spilled->chunks()) {
        ASSERT_EQ(1, chunk->length());
    }
}

TEST_F(ArrowRealtimeStoreTest, TestTwoPhaseSealDoesNotResurrectReclaimedSegment) {
    auto directory = UniqueTestDirectory::Create();
    ASSERT_NE(nullptr, directory);
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<ArrowRealtimeStore> store,
        ArrowRealtimeStore::Create(schema_, RealtimeStoreMode::APPEND_ONLY, StatisticsMode::NONE,
                                   directory->Str(), directory->GetFileSystem(), "zstd", 1,
                                   /*index_options=*/{}, pool_, arrow_pool_));
    ASSERT_NOK_WITH_MSG(store->SpillFrozenSegment(std::make_shared<ForeignSegment>()),
                        "requires a frozen memory segment");
    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<RealtimeSegmentHandle>> empty,
                         store->FreezeBuildingSegment());
    ASSERT_FALSE(empty.has_value());
    ASSERT_OK(store->Write(RealtimeWriteBatch{MakeBatch(R"([[0, 1, "a"]])"), OffsetRange(0, 1)}));
    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<RealtimeSegmentHandle>> frozen,
                         store->FreezeBuildingSegment());
    ASSERT_TRUE(frozen.has_value());
    ASSERT_GT(store->GetDataUsage().sealed_memory_bytes, 0);
    ASSERT_OK(store->Write(RealtimeWriteBatch{MakeBatch(R"([[1, 2, "b"]])"), OffsetRange(1, 2)}));
    const uint64_t building_bytes = store->GetDataUsage().building_memory_bytes;
    ASSERT_GT(building_bytes, 0);
    ASSERT_OK(store->AdvanceCommittedOffset(1));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeSegmentHandle> spilled,
                         store->SpillFrozenSegment(frozen.value()));
    ASSERT_EQ(OffsetRange(0, 1), spilled->GetOffsetRange());
    ASSERT_EQ(1, spilled->GetRowCount());
    const RealtimeStoreDataUsage usage = store->GetDataUsage();
    ASSERT_EQ(building_bytes, usage.building_memory_bytes);
    ASSERT_EQ(0, usage.sealed_memory_bytes);
    ASSERT_EQ(1, usage.building_row_count);
    ASSERT_EQ(0, usage.sealed_row_count);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> view, store->AcquireReadView());
    ASSERT_EQ(std::optional<OffsetRange>(OffsetRange(1, 2)), view->GetOffsetRange());
}

TEST_F(ArrowRealtimeStoreTest, TestRetiredSpillStorageIsReleasedByCaller) {
    auto directory = UniqueTestDirectory::Create();
    ASSERT_NE(nullptr, directory);
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<ArrowRealtimeStore> store,
        ArrowRealtimeStore::Create(schema_, RealtimeStoreMode::APPEND_ONLY, StatisticsMode::NONE,
                                   directory->Str(), directory->GetFileSystem(), "zstd", 1,
                                   /*index_options=*/{}, pool_, arrow_pool_));
    ASSERT_OK(store->Write(RealtimeWriteBatch{MakeBatch(R"([[0, 1, "a"]])"), OffsetRange(0, 1)}));
    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<RealtimeSegmentHandle>> segment,
                         store->SealForCommit());
    ASSERT_TRUE(segment.has_value());
    segment.reset();
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> retired,
                         store->RetireCommittedSegments(1));
    ASSERT_EQ(0, store->GetDataUsage().sealed_row_count);
    ASSERT_EQ(1, TestHelper::CountChannelFiles(directory->GetFileSystem(), directory->Str()));
    retired.reset();
    ASSERT_EQ(0, TestHelper::CountChannelFiles(directory->GetFileSystem(), directory->Str()));
}

TEST_F(ArrowRealtimeStoreTest, TestFactoryDoesNotSpillWithoutOption) {
    std::unique_ptr<UniqueTestDirectory> temp_directory = UniqueTestDirectory::Create();
    ASSERT_NE(nullptr, temp_directory);
    ArrowRealtimeStoreFactory factory;
    std::unique_ptr<ArrowSchema> write_schema = MakeReadSchema(schema_);
    RealtimeStoreCreateRequest request{std::move(write_schema), /*options=*/{}, pool_,
                                       RealtimeStoreMode::APPEND_ONLY, StatisticsMode::NONE};
    request.temp_directory = temp_directory->Str();
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeStore> realtime_store,
                         factory.Create(std::move(request)));
    std::shared_ptr<ArrowRealtimeStore> store =
        std::dynamic_pointer_cast<ArrowRealtimeStore>(realtime_store);
    ASSERT_NE(nullptr, store);
    ASSERT_OK(store->Write(RealtimeWriteBatch{MakeBatch(R"([[0, 1, "a"]])"), OffsetRange(0, 1)}));

    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<RealtimeSegmentHandle>> segment,
                         store->SealForCommit());
    ASSERT_TRUE(segment.has_value());
    ASSERT_GT(store->GetMemoryUsage(), 0);
}

TEST_F(ArrowRealtimeStoreTest, TestFactoryRejectsSpillWithoutTempDirectory) {
    ArrowRealtimeStoreFactory factory;
    std::unique_ptr<ArrowSchema> write_schema = MakeReadSchema(schema_);
    RealtimeStoreCreateRequest request{std::move(write_schema),
                                       {{Options::REALTIME_SPILL_ENABLED, "true"}},
                                       pool_,
                                       RealtimeStoreMode::APPEND_ONLY,
                                       StatisticsMode::NONE};
    ASSERT_NOK_WITH_MSG(factory.Create(std::move(request)),
                        "realtime.spill-enabled requires a non-empty temporary directory");
}

TEST_F(ArrowRealtimeStoreTest, TestFactoryRejectsFrameworkOwnedMode) {
    ArrowRealtimeStoreFactory factory;
    std::unique_ptr<ArrowSchema> write_schema = MakeReadSchema(schema_);
    RealtimeStoreCreateRequest request{std::move(write_schema), /*options=*/{}, pool_,
                                       RealtimeStoreMode::DEDUPLICATE, StatisticsMode::NONE};
    ASSERT_NOK_WITH_MSG(factory.Create(std::move(request)), "invalid real-time store mode");
}

TEST_F(ArrowRealtimeStoreTest, TestQuerySelectionUsesStatisticsWithProjectedSchema) {
    for (StatisticsMode mode : {StatisticsMode::FULL, StatisticsMode::NONE}) {
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ArrowRealtimeStore> store, CreateStore(mode));
        ASSERT_OK(store->Write(
            RealtimeWriteBatch{MakeBatch(R"([[0,0,"a"],[1,1,"b"]])"), OffsetRange(0, 2)}));
        ASSERT_OK(store->Write(
            RealtimeWriteBatch{MakeBatch(R"([[2,5,"c"],[3,10,"d"]])"), OffsetRange(2, 4)}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> view, store->AcquireReadView());
        // The predicate uses id's write position even though id is first in the projection.
        auto projected = arrow::schema({schema_->field(1), schema_->field(0)});
        auto read_schema = MakeReadSchema(projected);
        auto predicate =
            PredicateBuilder::GreaterThan(1, "id", FieldType::BIGINT, Literal(int64_t{7}));
        auto selection = std::make_shared<RoaringBitmap64>(RoaringBitmap64::From({0, 2, 3}));
        RealtimeQueryContext context{read_schema.get(),
                                     predicate,
                                     OffsetRange(0, 4),
                                     1024,
                                     selection,
                                     /*offset_deletions=*/nullptr,
                                     /*enable_index_pruning=*/false};
        ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> readers,
                             store->CreateQueryReaders(view, context));
        ASSERT_EQ(readers.size(), 1);
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                             ReadResultCollector::CollectResult(std::move(readers[0])));
        // Statistics prune whole batches; exact row filtering remains with the caller.
        ASSERT_EQ(ReadIds(result), mode == StatisticsMode::FULL ? (std::vector<int64_t>{5, 10})
                                                                : (std::vector<int64_t>{0, 5, 10}));
    }
}

TEST_F(ArrowRealtimeStoreTest, TestQuerySelectionAndDeletionsRemainIndependent) {
    for (bool spill : {false, true}) {
        std::unique_ptr<UniqueTestDirectory> directory = UniqueTestDirectory::Create();
        ASSERT_NE(nullptr, directory);
        ArrowRealtimeStoreFactory factory;
        RealtimeStoreCreateRequest request{
            MakeReadSchema(schema_),
            {{Options::REALTIME_SPILL_ENABLED, spill ? "true" : "false"}},
            pool_,
            RealtimeStoreMode::APPEND_ONLY,
            StatisticsMode::NONE};
        request.temp_directory = directory->Str();
        request.file_system = directory->GetFileSystem();
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeStore> store,
                             factory.Create(std::move(request)));
        ASSERT_OK(store->Write(
            RealtimeWriteBatch{MakeBatch(R"([[10,10,"a"],[20,20,"b"],[30,30,"c"],[40,40,"d"],
                         [50,50,"e"],[60,60,"f"],[70,70,"g"],[80,80,"h"]])"),
                               OffsetRange(10, 81)}));
        ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<RealtimeSegmentHandle>> segment,
                             store->SealForCommit());
        ASSERT_TRUE(segment.has_value());
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> view, store->AcquireReadView());
        auto deletions = std::make_shared<RoaringBitmap64>(RoaringBitmap64::From({20, 60, 99}));
        struct TestCase {
            std::shared_ptr<const RoaringBitmap64> selection;
            std::vector<int64_t> expected;
        };
        const std::vector<TestCase> cases{
            {nullptr, {10, 30, 40, 50, 70, 80}},
            {std::make_shared<RoaringBitmap64>(), {}},
            {std::make_shared<RoaringBitmap64>(RoaringBitmap64::From({30, 999})), {30}},
            {std::make_shared<RoaringBitmap64>(RoaringBitmap64::From({35, 999})), {}},
            {std::make_shared<RoaringBitmap64>(RoaringBitmap64::From({20})), {}},
            {std::make_shared<RoaringBitmap64>(RoaringBitmap64::From({10, 20, 30, 50, 60, 70})),
             {10, 30, 50, 70}}};
        for (const auto& test_case : cases) {
            auto read_schema = MakeReadSchema(schema_);
            RealtimeQueryContext context{read_schema.get(),
                                         /*predicate=*/nullptr,
                                         OffsetRange(0, 90),
                                         1024,
                                         test_case.selection,
                                         deletions,
                                         /*enable_index_pruning=*/false};
            ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> readers,
                                 store->CreateQueryReaders(view, context));
            ASSERT_EQ(1, readers.size());
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> result,
                                 ReadResultCollector::CollectResult(std::move(readers[0])));
            if (test_case.expected.empty()) {
                ASSERT_EQ(nullptr, result);
            } else {
                ASSERT_NE(nullptr, result);
                ASSERT_EQ(ReadIds(result), test_case.expected);
            }
        }
        ASSERT_EQ(*deletions, RoaringBitmap64::From({20, 60, 99}));
    }
}

TEST_F(ArrowRealtimeStoreTest, TestFullStatisticsPrunesNonMatchingBatch) {
    ArrowRealtimeStoreFactory factory;
    std::unique_ptr<ArrowSchema> write_schema = MakeReadSchema(schema_);
    RealtimeStoreCreateRequest request{std::move(write_schema),
                                       /*options=*/{}, pool_, RealtimeStoreMode::APPEND_ONLY,
                                       StatisticsMode::FULL};
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeStore> realtime_store,
                         factory.Create(std::move(request)));
    std::shared_ptr<ArrowRealtimeStore> store =
        std::dynamic_pointer_cast<ArrowRealtimeStore>(realtime_store);
    ASSERT_NE(nullptr, store);
    ASSERT_OK(store->Write(
        RealtimeWriteBatch{MakeBatch(R"([[0, 0, "a"], [1, 1, "b"]])"), OffsetRange(0, 2)}));
    ASSERT_OK(store->Write(
        RealtimeWriteBatch{MakeBatch(R"([[2, 10, "c"], [3, 11, "d"]])"), OffsetRange(2, 4)}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> view, store->AcquireReadView());

    std::unique_ptr<ArrowSchema> read_schema = MakeReadSchema(schema_);
    std::shared_ptr<Predicate> predicate = PredicateBuilder::GreaterThan(
        /*field_index=*/1, /*field_name=*/"id", FieldType::BIGINT, Literal(int64_t{5}));
    RealtimeQueryContext context{read_schema.get(),
                                 predicate,
                                 view->GetOffsetRange().value_or(OffsetRange(0, 0)),
                                 1024,
                                 /*selection=*/nullptr,
                                 /*offset_deletions=*/nullptr,
                                 /*enable_index_pruning=*/true};
    ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> readers,
                         store->CreateQueryReaders(view, context));
    ASSERT_EQ(1, readers.size());
    readers[0] =
        std::make_unique<RealtimeOffsetBatchReader>(std::move(readers[0]), OffsetRange(3, 4),
                                                    /*keep_offset=*/false);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> filtered,
                         ReadResultCollector::CollectResult(std::move(readers[0])));
    ASSERT_EQ(std::vector<int64_t>({11}), ReadIds(filtered));

    std::unique_ptr<ArrowSchema> unfiltered_read_schema = MakeReadSchema(schema_);
    RealtimeQueryContext unfiltered_context{
        unfiltered_read_schema.get(),
        /*predicate=*/nullptr,        view->GetOffsetRange().value_or(OffsetRange(0, 0)), 1024,
        /*selection=*/nullptr,
        /*offset_deletions=*/nullptr,
        /*enable_index_pruning=*/true};
    ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> unfiltered_readers,
                         store->CreateQueryReaders(view, unfiltered_context));
    ASSERT_EQ(1, unfiltered_readers.size());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> unfiltered,
                         ReadResultCollector::CollectResult(std::move(unfiltered_readers[0])));
    ASSERT_EQ(std::vector<int64_t>({0, 1, 10, 11}), ReadIds(unfiltered));
}

TEST_F(ArrowRealtimeStoreTest, GeospatialStatisticsKeepNullCountsWithoutBounds) {
    ASSERT_OK_AND_ASSIGN(auto geometry, GeospatialType::GeometryField("geo"));
    ASSERT_OK_AND_ASSIGN(auto geography, GeospatialType::GeographyField("geo"));
    for (const auto& field : {geometry, geography}) {
        SCOPED_TRACE(field->ToString(true));
        schema_ = arrow::schema(
            {DataField::ConvertDataFieldToArrowField(SpecialFields::RealtimeOffset()),
             arrow::field("id", arrow::int64()), field, arrow::field("bytes", arrow::binary())});
        ASSERT_OK_AND_ASSIGN(auto store, CreateStore(StatisticsMode::FULL));
        auto data =
            arrow::ipc::internal::json::ArrayFromJSON(arrow::struct_(schema_->fields()), R"([
                [0, 0, "\u0001\u0007\u0000\u0000\u0000\u0000\u0000\u0000\u0000", "a"],
                [1, 1, null, "z"]
            ])");
        ASSERT_TRUE(data.ok()) << data.status().ToString();
        ASSERT_OK_AND_ASSIGN(auto statistics, store->CollectStatistics(
                                                  checked_pointer_cast<arrow::StructArray>(*data)));
        ASSERT_TRUE(statistics);
        ASSERT_TRUE(statistics->min_values->field(2)->IsNull(0));
        ASSERT_TRUE(statistics->max_values->field(2)->IsNull(0));
        auto null_counts = checked_pointer_cast<arrow::Int64Array>(statistics->null_counts);
        ASSERT_EQ(null_counts->Value(2), 1);
        ASSERT_EQ(null_counts->Value(3), 0);
        ASSERT_EQ(
            checked_pointer_cast<arrow::BinaryArray>(statistics->min_values->field(3))->GetView(0),
            "a");
        ASSERT_EQ(
            checked_pointer_cast<arrow::BinaryArray>(statistics->max_values->field(3))->GetView(0),
            "z");
    }
}

TEST_F(ArrowRealtimeStoreTest, TestFullStatisticsPrunesNonMatchingTimeBatch) {
    schema_ = arrow::schema({
        DataField::ConvertDataFieldToArrowField(SpecialFields::RealtimeOffset()),
        arrow::field("id", arrow::int64()),
        arrow::field("t", arrow::time32(arrow::TimeUnit::MILLI)),
    });
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<ArrowRealtimeStore> store,
                         CreateStore(StatisticsMode::FULL));
    ASSERT_OK(store->Write(
        RealtimeWriteBatch{MakeBatch(R"([[0, 0, 0], [1, 1, 123]])"), OffsetRange(0, 2)}));
    ASSERT_OK(store->Write(RealtimeWriteBatch{
        MakeBatch(R"([[2, 10, 45296123], [3, 11, 86399999]])"), OffsetRange(2, 4)}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> view, store->AcquireReadView());

    auto projected = arrow::schema({schema_->field(0), schema_->field(1)});
    auto read_schema = MakeReadSchema(projected);
    std::shared_ptr<Predicate> predicate = PredicateBuilder::GreaterThan(
        /*field_index=*/2, /*field_name=*/"t", FieldType::TIME, Literal(FieldType::TIME, 1000));
    RealtimeQueryContext context{read_schema.get(),
                                 predicate,
                                 view->GetOffsetRange().value_or(OffsetRange(0, 0)),
                                 1024,
                                 /*selection=*/nullptr,
                                 /*offset_deletions=*/nullptr,
                                 /*enable_index_pruning=*/true};
    ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> readers,
                         store->CreateQueryReaders(view, context));
    ASSERT_EQ(1, readers.size());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> filtered,
                         ReadResultCollector::CollectResult(std::move(readers[0])));
    ASSERT_NE(nullptr, filtered);
    ASSERT_EQ(projected->field_names(), arrow::schema(filtered->type()->fields())->field_names());
    ASSERT_EQ(std::vector<int64_t>({10, 11}), ReadIds(filtered));
}

TEST_F(ArrowRealtimeStoreTest, TestMissingStatisticsRetainsNonMatchingBatch) {
    ASSERT_OK(store_->Write(
        RealtimeWriteBatch{MakeBatch(R"([[0, 0, "a"], [1, 1, "b"]])"), OffsetRange(0, 2)}));
    ASSERT_OK(store_->Write(
        RealtimeWriteBatch{MakeBatch(R"([[2, 10, "c"], [3, 11, "d"]])"), OffsetRange(2, 4)}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> view, store_->AcquireReadView());

    std::unique_ptr<ArrowSchema> read_schema = MakeReadSchema(schema_);
    std::shared_ptr<Predicate> predicate = PredicateBuilder::GreaterThan(
        /*field_index=*/1, /*field_name=*/"id", FieldType::BIGINT, Literal(int64_t{5}));
    RealtimeQueryContext context{read_schema.get(),
                                 predicate,
                                 view->GetOffsetRange().value_or(OffsetRange(0, 0)),
                                 1024,
                                 /*selection=*/nullptr,
                                 /*offset_deletions=*/nullptr,
                                 /*enable_index_pruning=*/true};
    ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> readers,
                         store_->CreateQueryReaders(view, context));
    ASSERT_EQ(1, readers.size());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> retained,
                         ReadResultCollector::CollectResult(std::move(readers[0])));
    ASSERT_EQ(std::vector<int64_t>({0, 1, 10, 11}), ReadIds(retained));
}

TEST_F(ArrowRealtimeStoreTest, TestHashIndexPinsHistoryAndUsesBothOffsetBounds) {
    ArrowRealtimeStoreFactory factory;
    RealtimeStoreCreateRequest request;
    request.write_schema = MakeReadSchema(schema_);
    request.memory_pool = pool_;
    request.options = {{"realtime.index.hash.columns", "id,value"}};
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeStore> store, factory.Create(std::move(request)));
    ASSERT_OK(store->Write(RealtimeWriteBatch{
        MakeBatch(R"([[10, 1, "a"], [13, 2, "a"], [20, 1, "b"]])"), OffsetRange(10, 21)}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> old_view, store->AcquireReadView());
    ASSERT_OK(
        store->Write(RealtimeWriteBatch{MakeBatch(R"([[25, 1, "a"]])"), OffsetRange(25, 26)}));
    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<RealtimeSegmentHandle>> segment,
                         store->SealForCommit());
    ASSERT_TRUE(segment.has_value());
    ASSERT_OK(
        store->Write(RealtimeWriteBatch{MakeBatch(R"([[30, 1, "a"]])"), OffsetRange(30, 31)}));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> current_view, store->AcquireReadView());
    ASSERT_OK(store->AdvanceCommittedOffset(26));

    std::unique_ptr<ArrowSchema> read_schema = MakeReadSchema(schema_);
    const std::shared_ptr<Predicate> key =
        PredicateBuilder::Equal(1, "id", FieldType::BIGINT, Literal(int64_t{1}));
    RealtimeQueryContext old_context{read_schema.get(),
                                     key,
                                     OffsetRange(0, 100),
                                     1024,
                                     /*selection=*/nullptr,
                                     /*offset_deletions=*/nullptr,
                                     /*enable_index_pruning=*/true};
    ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> old_readers,
                         store->CreateQueryReaders(old_view, old_context));
    ASSERT_EQ(1, old_readers.size());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> old_rows,
                         ReadResultCollector::CollectResult(std::move(old_readers[0])));
    ASSERT_EQ(std::vector<int64_t>({1, 1}), ReadIds(old_rows));

    read_schema = MakeReadSchema(schema_);
    const std::shared_ptr<Predicate> value =
        PredicateBuilder::Equal(2, "value", FieldType::STRING, Literal(FieldType::STRING, "a", 1));
    RealtimeQueryContext context{read_schema.get(),
                                 value,
                                 OffsetRange(11, 30),
                                 1,
                                 /*selection=*/nullptr,
                                 /*offset_deletions=*/nullptr,
                                 /*enable_index_pruning=*/true};
    ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> readers,
                         store->CreateQueryReaders(current_view, context));
    ASSERT_EQ(1, readers.size());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> rows,
                         ReadResultCollector::CollectResult(std::move(readers[0])));
    ASSERT_EQ(std::vector<int64_t>({2, 1}), ReadIds(rows));
}

TEST_F(ArrowRealtimeStoreTest, TestQueryResultsWithOffsetBounds) {
    for (bool indexed : {false, true}) {
        std::map<std::string, std::string> options;
        if (indexed) {
            options["realtime.index.hash.columns"] = "id";
        }
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ArrowRealtimeStore> store,
                             ArrowRealtimeStore::Create(schema_, RealtimeStoreMode::APPEND_ONLY,
                                                        StatisticsMode::NONE, "", nullptr, "zstd",
                                                        1, options, pool_, arrow_pool_));
        ASSERT_OK(store->Write(RealtimeWriteBatch{
            MakeBatch(
                R"([[10, 1, "a"], [13, 2, "b"], [20, 1, "c"], [25, 2, "d"], [30, 1, "e"], [35, 1, "f"]])"),
            OffsetRange(10, 36)}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> view, store->AcquireReadView());
        const std::shared_ptr<Predicate> key =
            PredicateBuilder::Equal(1, "id", FieldType::BIGINT, Literal(int64_t{1}));
        const std::shared_ptr<arrow::Schema> read_schema =
            arrow::schema({schema_->field(0), schema_->field(2)});
        const std::shared_ptr<arrow::Array> expected =
            arrow::ipc::internal::json::ArrayFromJSON(
                arrow::struct_(
                    {arrow::field(SpecialFields::RealtimeOffset().Name(), arrow::int64()),
                     arrow::field("value", arrow::utf8())}),
                indexed ? R"([[20, "c"], [30, "e"]])"
                        : R"([[13, "b"], [20, "c"], [25, "d"], [30, "e"]])")
                .ValueOrDie();
        for (int32_t batch_size : {2, 1024}) {
            std::unique_ptr<ArrowSchema> c_schema = MakeReadSchema(read_schema);
            RealtimeQueryContext context{c_schema.get(),
                                         key,
                                         OffsetRange(11, 31),
                                         batch_size,
                                         /*selection=*/nullptr,
                                         /*offset_deletions=*/nullptr,
                                         /*enable_index_pruning=*/true};
            ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> readers,
                                 store->CreateQueryReaders(view, context));
            ASSERT_EQ(1, readers.size());
            readers[0] = std::make_unique<RealtimeOffsetBatchReader>(
                std::move(readers[0]), context.offset_range, /*keep_offset=*/true);
            ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> rows,
                                 ReadResultCollector::CollectResult(std::move(readers[0])));
            ASSERT_TRUE(rows->Equals(arrow::ChunkedArray(expected))) << rows->ToString();
        }
    }
}

TEST_F(ArrowRealtimeStoreTest, TestQueryBoundsExcludeUnreclaimedPrefixAndLaterWrites) {
    for (bool indexed : {false, true}) {
        std::map<std::string, std::string> options;
        if (indexed) {
            options["realtime.index.hash.columns"] = "id";
        }
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<ArrowRealtimeStore> store,
                             ArrowRealtimeStore::Create(schema_, RealtimeStoreMode::APPEND_ONLY,
                                                        StatisticsMode::NONE, "", nullptr, "zstd",
                                                        1, options, pool_, arrow_pool_));
        ASSERT_OK(store->Write(RealtimeWriteBatch{
            MakeBatch(R"([[10, 1, "disk-a"], [13, 1, "disk-b"]])"), OffsetRange(10, 14)}));
        ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<RealtimeSegmentHandle>> segment,
                             store->SealForCommit());
        ASSERT_TRUE(segment.has_value());
        ASSERT_OK(store->Write(
            RealtimeWriteBatch{MakeBatch(R"([[20, 1, "memory"]])"), OffsetRange(20, 21)}));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> view, store->AcquireReadView());
        ASSERT_OK(store->Write(
            RealtimeWriteBatch{MakeBatch(R"([[25, 1, "later"]])"), OffsetRange(25, 26)}));
        // Disk covers [0, 14); the pinned view excludes offset 25, while old memory remains.
        ASSERT_EQ(2, store->GetDataUsage().sealed_row_count);
        ASSERT_EQ(2, store->GetDataUsage().building_row_count);
        std::unique_ptr<ArrowSchema> read_schema = MakeReadSchema(schema_);
        const std::shared_ptr<Predicate> key =
            PredicateBuilder::Equal(1, "id", FieldType::BIGINT, Literal(int64_t{1}));
        RealtimeQueryContext context{read_schema.get(),
                                     key,
                                     OffsetRange(14, 21),
                                     1024,
                                     /*selection=*/nullptr,
                                     /*offset_deletions=*/nullptr,
                                     /*enable_index_pruning=*/true};
        ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> readers,
                             store->CreateQueryReaders(view, context));
        ASSERT_EQ(1, readers.size());
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> rows,
                             ReadResultCollector::CollectResult(std::move(readers[0])));
        ASSERT_EQ(std::vector<int64_t>({1}), ReadIds(rows));
        const std::shared_ptr<arrow::StructArray> batch =
            checked_pointer_cast<arrow::StructArray>(rows->chunk(0));
        const std::shared_ptr<arrow::StringArray> values =
            checked_pointer_cast<arrow::StringArray>(batch->GetFieldByName("value"));
        ASSERT_EQ("memory", values->GetString(0));
    }
}

TEST_F(ArrowRealtimeStoreTest, TestColumnsOptionsRejectIndexesForPrimaryKeyStore) {
    ASSERT_NOK_WITH_MSG(
        ArrowRealtimeStore::Create(schema_, RealtimeStoreMode::PRIMARY_KEY, StatisticsMode::NONE,
                                   "", nullptr, "zstd", 1, {{"realtime.index.hash.columns", "id"}},
                                   pool_, arrow_pool_),
        "real-time query indexes require an append-store delegate");
}

TEST_F(ArrowRealtimeStoreTest, TestHashIndexRemainsInMemoryAcrossSpill) {
    auto directory = UniqueTestDirectory::Create();
    ASSERT_NE(nullptr, directory);
    ArrowRealtimeStoreFactory factory;
    RealtimeStoreCreateRequest request;
    request.write_schema = MakeReadSchema(schema_);
    request.memory_pool = pool_;
    request.options = {{"realtime.index.hash.columns", "id,value"},
                       {Options::REALTIME_SPILL_ENABLED, "true"}};
    request.temp_directory = directory->Str();
    request.file_system = directory->GetFileSystem();
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeStore> store, factory.Create(std::move(request)));
    ASSERT_OK(store->Write(RealtimeWriteBatch{
        MakeBatch(R"([[10, 1, "a"], [13, 2, "b"], [20, 1, "c"]])"), OffsetRange(10, 21)}));
    ASSERT_OK_AND_ASSIGN(std::optional<std::shared_ptr<RealtimeSegmentHandle>> segment,
                         store->SealForCommit());
    ASSERT_TRUE(segment.has_value());
    ASSERT_GT(store->GetDataUsage().sealed_memory_bytes, 0);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> view, store->AcquireReadView());
    ASSERT_OK(store->AdvanceCommittedOffset(21));
    std::unique_ptr<ArrowSchema> read_schema = MakeReadSchema(schema_);
    const std::shared_ptr<Predicate> key =
        PredicateBuilder::Equal(1, "id", FieldType::BIGINT, Literal(int64_t{1}));
    RealtimeQueryContext context{read_schema.get(),
                                 key,
                                 OffsetRange(11, 21),
                                 1024,
                                 /*selection=*/nullptr,
                                 /*offset_deletions=*/nullptr,
                                 /*enable_index_pruning=*/true};
    ASSERT_OK_AND_ASSIGN(std::vector<std::unique_ptr<BatchReader>> readers,
                         store->CreateQueryReaders(view, context));
    ASSERT_EQ(1, readers.size());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> rows,
                         ReadResultCollector::CollectResult(std::move(readers[0])));
    ASSERT_EQ(std::vector<int64_t>({1}), ReadIds(rows));
}

TEST_F(ArrowRealtimeStoreTest, TestRejectsHandlesFromAnotherStoreImplementation) {
    ASSERT_NOK_WITH_MSG(store_->CreateCommitReaders(std::make_shared<ForeignSegment>()),
                        "segment was not created by the Arrow real-time store");

    std::unique_ptr<ArrowSchema> read_schema = MakeReadSchema(schema_);
    RealtimeQueryContext context{read_schema.get(),
                                 /*predicate=*/nullptr,
                                 OffsetRange(0, 0),
                                 1024,
                                 /*selection=*/nullptr,
                                 /*offset_deletions=*/nullptr,
                                 /*enable_index_pruning=*/true};
    ASSERT_NOK_WITH_MSG(store_->CreateQueryReaders(std::make_shared<ForeignReadView>(), context),
                        "read view was not created by the Arrow real-time store");

    read_schema->release(read_schema.get());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<RealtimeReadView> view, store_->AcquireReadView());
    context.read_schema = nullptr;
    ASSERT_NOK_WITH_MSG(store_->CreateQueryReaders(view, context), "mem query read schema is null");
}

}  // namespace paimon::test
