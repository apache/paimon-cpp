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

#include "paimon/core/manifest/index_manifest_file_handler.h"

#include <algorithm>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "arrow/api.h"
#include "arrow/io/memory.h"
#include "arrow/ipc/api.h"
#include "gtest/gtest.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/core/core_options.h"
#include "paimon/core/deletionvectors/deletion_vectors_index_file.h"
#include "paimon/core/global_index/centroid_index_meta.h"
#include "paimon/core/index/index_file_meta.h"
#include "paimon/core/manifest/file_kind.h"
#include "paimon/core/manifest/index_manifest_file.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/defs.h"
#include "paimon/format/file_format.h"
#include "paimon/format/file_format_factory.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/testing/utils/binary_row_generator.h"
#include "paimon/testing/utils/counting_cache_test_utils.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {

class IndexManifestFileHandlerTest : public testing::Test {
 protected:
    void SetUp() override {
        pool_ = GetDefaultPool();
        dir_ = UniqueTestDirectory::Create();
        ASSERT_TRUE(dir_ != nullptr);
    }

    Result<std::unique_ptr<IndexManifestFile>> CreateManifestFile(
        BucketMode bucket_mode, const std::string& file_format_identifier = "avro",
        const std::shared_ptr<Cache>& cache = nullptr) const {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileFormat> file_format,
                               FileFormatFactory::Get(file_format_identifier, {}));
        auto schema = arrow::schema({arrow::field("f0", arrow::int32())});
        PAIMON_ASSIGN_OR_RAISE(
            std::shared_ptr<FileStorePathFactory> path_factory,
            FileStorePathFactory::Create(
                dir_->Str(), schema, /*partition_keys=*/{}, /*default_part_value=*/"",
                file_format->Identifier(), /*data_file_prefix=*/"data-",
                /*legacy_partition_name_enabled=*/true, /*external_paths=*/{},
                /*global_index_external_paths=*/{},
                /*index_file_in_data_file_dir=*/false, /*external_path_weights=*/{}, pool_));
        PAIMON_ASSIGN_OR_RAISE(CoreOptions options, CoreOptions::FromMap({}));
        options.WithCache(cache);
        return IndexManifestFile::Create(dir_->GetFileSystem(), file_format, "zstd", path_factory,
                                         bucket_mode, pool_, options);
    }

    static IndexManifestEntry MakeEntry(const FileKind& kind, const BinaryRow& partition,
                                        int32_t bucket, const std::string& index_type,
                                        const std::string& file_name, int64_t row_count) {
        return IndexManifestEntry(
            kind, partition, bucket,
            std::make_shared<IndexFileMeta>(index_type, file_name, /*file_size=*/row_count * 10,
                                            row_count, /*dv_ranges=*/std::nullopt,
                                            /*external_path=*/std::nullopt));
    }

    static IndexManifestEntry MakeDvEntry(const FileKind& kind, const BinaryRow& partition,
                                          int32_t bucket, const std::string& file_name,
                                          const std::vector<std::string>& data_file_names,
                                          int64_t row_count) {
        LinkedHashMap<std::string, DeletionVectorMeta> dv_ranges;
        int32_t offset = 0;
        for (const auto& data_file_name : data_file_names) {
            dv_ranges.insert(data_file_name,
                             DeletionVectorMeta(data_file_name, offset, /*length=*/10,
                                                /*cardinality=*/std::nullopt));
            offset += 10;
        }
        return IndexManifestEntry(
            kind, partition, bucket,
            std::make_shared<IndexFileMeta>(DeletionVectorsIndexFile::DELETION_VECTORS_INDEX,
                                            file_name, /*file_size=*/row_count * 10, row_count,
                                            dv_ranges, /*external_path=*/std::nullopt));
    }

    std::shared_ptr<MemoryPool> pool_;
    std::unique_ptr<UniqueTestDirectory> dir_;
};

TEST_F(IndexManifestFileHandlerTest, DecodedCacheReusesIpcAcrossReaders) {
    auto cache = std::make_shared<CountingRoutingCache>(CacheKind::MANIFEST, 1024 * 1024);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<IndexManifestFile> writer,
                         CreateManifestFile(BucketMode::HASH_FIXED, "avro", cache));
    const std::vector<IndexManifestEntry> expected = {
        MakeDvEntry(FileKind::Add(), BinaryRow::EmptyRow(), 0, "dv-0", {"data-a", "data-b"}, 10),
        MakeEntry(FileKind::Add(), BinaryRow::EmptyRow(), 1, "BTREE", "index-1", 20)};
    using WrittenFile = std::pair<std::string, int64_t>;
    ASSERT_OK_AND_ASSIGN(WrittenFile written, writer->WriteWithoutRolling(expected));
    std::vector<IndexManifestEntry> cold;
    ASSERT_OK(writer->Read(written.first, nullptr, written.second, &cold));
    ASSERT_EQ(expected, cold);
    auto key = CacheKey::ForKind(
        PathUtil::JoinPath(FileStorePathFactory::ManifestPath(dir_->Str()), written.first),
        /*position=*/0, /*length=*/-1, CacheKind::MANIFEST);
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<CacheValue> cached,
        cache->Get(key,
                   [](const std::shared_ptr<CacheKey>&) -> Result<std::shared_ptr<CacheValue>> {
                       return Status::Invalid("index manifest was not cached");
                   }));
    ASSERT_TRUE(cached);
    auto segment = CacheValue::Get<const MemorySegment>(cached);
    ASSERT_TRUE(segment);
    auto buffer = std::make_shared<arrow::Buffer>(reinterpret_cast<const uint8_t*>(segment->Data()),
                                                  segment->Size());
    auto ipc = arrow::ipc::RecordBatchStreamReader::Open(
        std::make_shared<arrow::io::BufferReader>(buffer));
    ASSERT_TRUE(ipc.ok()) << ipc.status().ToString();
    auto batch = ipc.ValueOrDie()->Next();
    ASSERT_TRUE(batch.ok()) << batch.status().ToString();
    ASSERT_TRUE(batch.ValueOrDie());
    ASSERT_EQ(expected.size(), batch.ValueOrDie()->num_rows());
    writer->DeleteQuietly(written.first);
    writer.reset();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<IndexManifestFile> reader,
                         CreateManifestFile(BucketMode::HASH_FIXED, "avro", cache));
    std::vector<IndexManifestEntry> warm;
    ASSERT_OK(reader->Read(written.first, nullptr, written.second, &warm));
    ASSERT_EQ(expected, warm);
    ASSERT_EQ(1, cache->SupplierCallCount());
    cache->Invalidate(key);
    ASSERT_EQ(0, cache->Size());
    ASSERT_NOK(reader->Read(written.first, nullptr, written.second, &warm));
}

TEST_F(IndexManifestFileHandlerTest, GlobalCombinerDeletesThenAddsByFileName) {
    ASSERT_OK_AND_ASSIGN(auto index_manifest_file, CreateManifestFile(BucketMode::HASH_FIXED));

    auto partition = BinaryRow::EmptyRow();
    std::vector<IndexManifestEntry> previous_entries = {
        MakeEntry(FileKind::Add(), partition, /*bucket=*/0, /*index_type=*/"BTREE", "global-0", 1)};

    ASSERT_OK_AND_ASSIGN(std::string previous_manifest,
                         IndexManifestFileHandler::Write(
                             /*previous_index_manifest=*/std::nullopt, previous_entries,
                             BucketMode::HASH_FIXED, index_manifest_file.get()));

    auto wrong_bucket = MakeEntry(FileKind::Delete(), partition, /*bucket=*/999,
                                  /*index_type=*/"BTREE", "global-0", 1);
    ASSERT_NOK_WITH_MSG(
        IndexManifestFileHandler::Write(previous_manifest, {wrong_bucket}, BucketMode::HASH_FIXED,
                                        index_manifest_file.get()),
        "metadata has changed");

    std::vector<IndexManifestEntry> new_entries = {
        MakeEntry(FileKind::Delete(), partition, /*bucket=*/0, /*index_type=*/"BTREE", "global-0",
                  1),
        MakeEntry(FileKind::Add(), partition, /*bucket=*/1, /*index_type=*/"BTREE", "global-0", 2)};

    ASSERT_OK_AND_ASSIGN(
        std::string current_manifest,
        IndexManifestFileHandler::Write(previous_manifest, new_entries, BucketMode::HASH_FIXED,
                                        index_manifest_file.get()));

    std::vector<IndexManifestEntry> written_entries;
    ASSERT_OK(index_manifest_file->Read(current_manifest, /*filter=*/nullptr,
                                        /*file_size=*/std::nullopt, &written_entries));
    ASSERT_EQ(written_entries.size(), 1);
    ASSERT_EQ(written_entries[0].index_file->FileName(), "global-0");
    ASSERT_EQ(written_entries[0].index_file->RowCount(), 2);
}

TEST_F(IndexManifestFileHandlerTest, GlobalCombinerReplacesWholeCentroidRange) {
    constexpr auto mode = BucketMode::BUCKET_UNAWARE;
    ASSERT_OK_AND_ASSIGN(auto manifest, CreateManifestFile(mode));
    auto entry = [&](const std::string& name, char role, int32_t count_or_id,
                     int64_t start) -> Result<IndexManifestEntry> {
        PAIMON_ASSIGN_OR_RAISE(
            GlobalIndexIOMeta file,
            CentroidIndexMeta::Wrap(GlobalIndexIOMeta(name, 100, 4, nullptr), role, count_or_id,
                                    /*row_id_offset=*/0,
                                    /*row_range_size=*/role == CentroidIndexMeta::kRouter ? 0 : 8,
                                    pool_));
        GlobalIndexMeta meta(start, start + 7, /*index_field_id=*/2, std::nullopt, file.metadata);
        return IndexManifestEntry(
            FileKind::Add(), BinaryRow::EmptyRow(), /*bucket=*/0,
            std::make_shared<IndexFileMeta>("lumina", name, file.file_size, file.row_count,
                                            std::nullopt, std::nullopt, meta));
    };
    ASSERT_OK_AND_ASSIGN(auto router, entry("router", CentroidIndexMeta::kRouter, 2, 0));
    ASSERT_OK_AND_ASSIGN(auto first, entry("first", CentroidIndexMeta::kShard, 0, 0));
    ASSERT_OK_AND_ASSIGN(auto second, entry("second", CentroidIndexMeta::kShard, 1, 0));
    ASSERT_OK_AND_ASSIGN(auto adjacent_router,
                         entry("adjacent-router", CentroidIndexMeta::kRouter, 1, 8));
    ASSERT_OK_AND_ASSIGN(auto adjacent, entry("adjacent", CentroidIndexMeta::kShard, 0, 8));
    ASSERT_OK_AND_ASSIGN(auto previous,
                         IndexManifestFileHandler::Write(
                             std::nullopt, {router, first, second, adjacent_router, adjacent}, mode,
                             manifest.get()));

    router.kind = FileKind::Delete();
    first.kind = FileKind::Delete();
    second.kind = FileKind::Delete();
    ASSERT_NOK_WITH_MSG(IndexManifestFileHandler::Write(previous, {router}, mode, manifest.get()),
                        "Cannot partially delete a centroid index generation");
    ASSERT_NOK_WITH_MSG(IndexManifestFileHandler::Write(previous, {first}, mode, manifest.get()),
                        "Cannot partially delete a centroid index generation");
    ASSERT_OK_AND_ASSIGN(auto replacement, entry("replacement", CentroidIndexMeta::kShard, 0, 0));
    ASSERT_NOK_WITH_MSG(
        IndexManifestFileHandler::Write(previous, {replacement}, mode, manifest.get()),
        "overlaps retained file");
    // [15, 22] shares only the last row of the retained range [8, 15].
    ASSERT_OK_AND_ASSIGN(auto overlap, entry("overlap", CentroidIndexMeta::kShard, 0, 15));
    ASSERT_NOK_WITH_MSG(IndexManifestFileHandler::Write(previous, {overlap}, mode, manifest.get()),
                        "overlaps retained file");

    ASSERT_OK_AND_ASSIGN(auto new_router, entry("new-router", CentroidIndexMeta::kRouter, 1, 0));
    ASSERT_OK_AND_ASSIGN(
        auto current,
        IndexManifestFileHandler::Write(previous, {router, first, second, new_router, replacement},
                                        mode, manifest.get()));
    std::vector<IndexManifestEntry> entries;
    ASSERT_OK(manifest->Read(current, /*filter=*/nullptr, /*file_size=*/std::nullopt, &entries));
    ASSERT_EQ(entries.size(), 4u);
    for (const auto& expected : {new_router, replacement, adjacent_router, adjacent}) {
        ASSERT_NE(std::find(entries.begin(), entries.end(), expected), entries.end());
    }
}

TEST_F(IndexManifestFileHandlerTest, BucketedCombinerUsesPartitionBucketAndIndexType) {
    ASSERT_OK_AND_ASSIGN(auto index_manifest_file, CreateManifestFile(BucketMode::HASH_FIXED));

    auto partition_10 = BinaryRowGenerator::GenerateRow({10}, pool_.get());
    std::vector<IndexManifestEntry> previous_entries = {
        MakeEntry(FileKind::Add(), partition_10, /*bucket=*/0,
                  DeletionVectorsIndexFile::DELETION_VECTORS_INDEX, "dv-0-old", 10),
        MakeEntry(FileKind::Add(), partition_10, /*bucket=*/1,
                  DeletionVectorsIndexFile::DELETION_VECTORS_INDEX, "dv-1-keep", 11)};

    ASSERT_OK_AND_ASSIGN(std::string previous_manifest,
                         IndexManifestFileHandler::Write(
                             /*previous_index_manifest=*/std::nullopt, previous_entries,
                             BucketMode::HASH_FIXED, index_manifest_file.get()));

    std::vector<IndexManifestEntry> new_entries = {
        MakeEntry(FileKind::Delete(), partition_10, /*bucket=*/0,
                  DeletionVectorsIndexFile::DELETION_VECTORS_INDEX, "ignored", 10),
        MakeEntry(FileKind::Add(), partition_10, /*bucket=*/0,
                  DeletionVectorsIndexFile::DELETION_VECTORS_INDEX, "dv-0-new", 12)};

    ASSERT_OK_AND_ASSIGN(
        std::string current_manifest,
        IndexManifestFileHandler::Write(previous_manifest, new_entries, BucketMode::HASH_FIXED,
                                        index_manifest_file.get()));

    std::vector<IndexManifestEntry> written_entries;
    ASSERT_OK(index_manifest_file->Read(current_manifest, /*filter=*/nullptr,
                                        /*file_size=*/std::nullopt, &written_entries));
    ASSERT_EQ(written_entries.size(), 2);

    bool found_bucket0 = false;
    bool found_bucket1 = false;
    for (const auto& entry : written_entries) {
        if (entry.bucket == 0) {
            found_bucket0 = true;
            ASSERT_EQ(entry.index_file->FileName(), "dv-0-new");
            ASSERT_EQ(entry.index_file->RowCount(), 12);
        } else if (entry.bucket == 1) {
            found_bucket1 = true;
            ASSERT_EQ(entry.index_file->FileName(), "dv-1-keep");
            ASSERT_EQ(entry.index_file->RowCount(), 11);
        }
    }
    ASSERT_TRUE(found_bucket0);
    ASSERT_TRUE(found_bucket1);
}

TEST_F(IndexManifestFileHandlerTest, BucketedCombinerOverwritesDuplicateAddedEntries) {
    ASSERT_OK_AND_ASSIGN(auto index_manifest_file, CreateManifestFile(BucketMode::HASH_FIXED));

    auto partition = BinaryRowGenerator::GenerateRow({10}, pool_.get());
    std::vector<IndexManifestEntry> new_entries = {
        MakeEntry(FileKind::Add(), partition, /*bucket=*/0,
                  DeletionVectorsIndexFile::DELETION_VECTORS_INDEX, "dv-0-old", 10),
        MakeEntry(FileKind::Add(), partition, /*bucket=*/0,
                  DeletionVectorsIndexFile::DELETION_VECTORS_INDEX, "dv-0-new", 20)};

    ASSERT_OK_AND_ASSIGN(std::string current_manifest,
                         IndexManifestFileHandler::Write(
                             /*previous_index_manifest=*/std::nullopt, new_entries,
                             BucketMode::HASH_FIXED, index_manifest_file.get()));

    std::vector<IndexManifestEntry> written_entries;
    ASSERT_OK(index_manifest_file->Read(current_manifest, /*filter=*/nullptr,
                                        /*file_size=*/std::nullopt, &written_entries));
    ASSERT_EQ(written_entries.size(), 1);
    ASSERT_EQ(written_entries[0].index_file->FileName(), "dv-0-new");
    ASSERT_EQ(written_entries[0].index_file->RowCount(), 20);
}

TEST_F(IndexManifestFileHandlerTest, GlobalCombinerOverwritesDuplicateAddedEntries) {
    ASSERT_OK_AND_ASSIGN(auto index_manifest_file, CreateManifestFile(BucketMode::HASH_FIXED));

    auto partition = BinaryRow::EmptyRow();
    std::vector<IndexManifestEntry> new_entries = {
        MakeEntry(FileKind::Add(), partition, /*bucket=*/0, /*index_type=*/"BTREE", "global-0", 10),
        MakeEntry(FileKind::Add(), partition, /*bucket=*/0, /*index_type=*/"BTREE", "global-0",
                  20)};

    ASSERT_OK_AND_ASSIGN(std::string current_manifest,
                         IndexManifestFileHandler::Write(
                             /*previous_index_manifest=*/std::nullopt, new_entries,
                             BucketMode::HASH_FIXED, index_manifest_file.get()));

    std::vector<IndexManifestEntry> written_entries;
    ASSERT_OK(index_manifest_file->Read(current_manifest, /*filter=*/nullptr,
                                        /*file_size=*/std::nullopt, &written_entries));
    ASSERT_EQ(written_entries.size(), 1);
    ASSERT_EQ(written_entries[0].index_file->FileName(), "global-0");
    ASSERT_EQ(written_entries[0].index_file->RowCount(), 20);
}

TEST_F(IndexManifestFileHandlerTest, LegacyManifestFormatIsReadOnly) {
    ASSERT_OK_AND_ASSIGN(
        auto index_manifest_file,
        CreateManifestFile(BucketMode::HASH_FIXED, /*file_format_identifier=*/"orc"));
    auto partition = BinaryRow::EmptyRow();
    std::vector<IndexManifestEntry> entries = {
        MakeEntry(FileKind::Add(), partition, /*bucket=*/0, /*index_type=*/"BTREE", "global-0", 1)};

    ASSERT_NOK_WITH_MSG(index_manifest_file->WriteIndexFiles(std::nullopt, entries),
                        "manifest.format 'orc' is read-only");
}

TEST_F(IndexManifestFileHandlerTest, GlobalDvCombinerReplacesIndexFileInBucketUnawareMode) {
    ASSERT_OK_AND_ASSIGN(auto index_manifest_file, CreateManifestFile(BucketMode::BUCKET_UNAWARE));

    auto partition = BinaryRow::EmptyRow();
    // an unaware bucket table writes every index file under bucket 0, so only the index file
    // name tells the two entries apart
    std::vector<IndexManifestEntry> previous_entries = {
        MakeDvEntry(FileKind::Add(), partition, /*bucket=*/0, "dv-0", {"data-0.orc"}, 1),
        MakeDvEntry(FileKind::Add(), partition, /*bucket=*/0, "dv-1", {"data-1.orc"}, 1)};

    ASSERT_OK_AND_ASSIGN(std::string previous_manifest,
                         IndexManifestFileHandler::Write(
                             /*previous_index_manifest=*/std::nullopt, previous_entries,
                             BucketMode::BUCKET_UNAWARE, index_manifest_file.get()));

    // updating the vector of data-0.orc replaces its index file, and the data file it covers
    // moves to the new one
    std::vector<IndexManifestEntry> new_entries = {
        MakeDvEntry(FileKind::Delete(), partition, /*bucket=*/0, "dv-0", {"data-0.orc"}, 1),
        MakeDvEntry(FileKind::Add(), partition, /*bucket=*/0, "dv-0-new", {"data-0.orc"}, 2)};

    ASSERT_OK_AND_ASSIGN(
        std::string current_manifest,
        IndexManifestFileHandler::Write(previous_manifest, new_entries, BucketMode::BUCKET_UNAWARE,
                                        index_manifest_file.get()));

    std::vector<IndexManifestEntry> written_entries;
    ASSERT_OK(index_manifest_file->Read(current_manifest, /*filter=*/nullptr,
                                        /*file_size=*/std::nullopt, &written_entries));
    ASSERT_EQ(written_entries.size(), 2);
    std::set<std::string> written_file_names;
    for (const auto& entry : written_entries) {
        written_file_names.insert(entry.index_file->FileName());
    }
    ASSERT_EQ(written_file_names, (std::set<std::string>{"dv-0-new", "dv-1"}));

    // the same replacement with the added entry listed first: the delta carries no order the
    // commit path is bound to, so the added entry must not be read as a second vector for
    // data-0.orc just because its delete trails it
    std::vector<IndexManifestEntry> reordered_entries = {
        MakeDvEntry(FileKind::Add(), partition, /*bucket=*/0, "dv-0-newer", {"data-0.orc"}, 3),
        MakeDvEntry(FileKind::Delete(), partition, /*bucket=*/0, "dv-0-new", {"data-0.orc"}, 2)};

    ASSERT_OK_AND_ASSIGN(
        std::string reordered_manifest,
        IndexManifestFileHandler::Write(current_manifest, reordered_entries,
                                        BucketMode::BUCKET_UNAWARE, index_manifest_file.get()));

    written_entries.clear();
    ASSERT_OK(index_manifest_file->Read(reordered_manifest, /*filter=*/nullptr,
                                        /*file_size=*/std::nullopt, &written_entries));
    ASSERT_EQ(written_entries.size(), 2);
    written_file_names.clear();
    for (const auto& entry : written_entries) {
        written_file_names.insert(entry.index_file->FileName());
    }
    ASSERT_EQ(written_file_names, (std::set<std::string>{"dv-0-newer", "dv-1"}));
}

TEST_F(IndexManifestFileHandlerTest, DynamicBucketDvUsesBucketedCombiner) {
    ASSERT_OK_AND_ASSIGN(auto index_manifest_file, CreateManifestFile(BucketMode::HASH_DYNAMIC));

    auto partition = BinaryRow::EmptyRow();
    std::vector<IndexManifestEntry> previous_entries = {
        MakeDvEntry(FileKind::Add(), partition, /*bucket=*/0, "dv-0", {"data-0.orc"}, 1),
        MakeDvEntry(FileKind::Add(), partition, /*bucket=*/1, "dv-1", {"data-1.orc"}, 1)};
    ASSERT_OK_AND_ASSIGN(std::optional<std::string> previous_manifest,
                         index_manifest_file->WriteIndexFiles(
                             /*previous_index_manifest=*/std::nullopt, previous_entries));
    ASSERT_TRUE(previous_manifest.has_value());

    // a dynamic bucket table rewrites the whole index file of a bucket, so the added entry
    // replaces dv-0 by (partition, bucket) although it is not deleted by name
    std::vector<IndexManifestEntry> new_entries = {MakeDvEntry(
        FileKind::Add(), partition, /*bucket=*/0, "dv-0-new", {"data-0.orc", "data-2.orc"}, 2)};
    ASSERT_OK_AND_ASSIGN(std::optional<std::string> current_manifest,
                         index_manifest_file->WriteIndexFiles(previous_manifest, new_entries));
    ASSERT_TRUE(current_manifest.has_value());

    std::vector<IndexManifestEntry> written_entries;
    ASSERT_OK(index_manifest_file->Read(current_manifest.value(), /*filter=*/nullptr,
                                        /*file_size=*/std::nullopt, &written_entries));
    std::set<std::string> written_file_names;
    for (const auto& entry : written_entries) {
        written_file_names.insert(entry.index_file->FileName());
    }
    ASSERT_EQ(written_file_names, (std::set<std::string>{"dv-0-new", "dv-1"}));

    // the same delta in bucket unaware mode covers data-0.orc twice
    ASSERT_OK_AND_ASSIGN(auto unaware_manifest_file,
                         CreateManifestFile(BucketMode::BUCKET_UNAWARE));
    ASSERT_NOK_WITH_MSG(unaware_manifest_file->WriteIndexFiles(previous_manifest, new_entries),
                        "Trying to add a second deletion vector for data file data-0.orc");
}

TEST_F(IndexManifestFileHandlerTest, GlobalDvCombinerRejectsInconsistentDelta) {
    ASSERT_OK_AND_ASSIGN(auto index_manifest_file, CreateManifestFile(BucketMode::BUCKET_UNAWARE));

    auto partition = BinaryRow::EmptyRow();
    std::vector<IndexManifestEntry> previous_entries = {
        MakeDvEntry(FileKind::Add(), partition, /*bucket=*/0, "dv-0", {"data-0.orc"}, 1)};

    ASSERT_OK_AND_ASSIGN(std::string previous_manifest,
                         IndexManifestFileHandler::Write(
                             /*previous_index_manifest=*/std::nullopt, previous_entries,
                             BucketMode::BUCKET_UNAWARE, index_manifest_file.get()));

    // every delta below was built against a base the previous manifest is not, so applying it
    // would leave the read either with two vectors for one data file or with none
    {
        // adding a vector for data-0.orc without dropping the one it already has
        std::vector<IndexManifestEntry> new_entries = {
            MakeDvEntry(FileKind::Add(), partition, /*bucket=*/0, "dv-1", {"data-0.orc"}, 1)};

        ASSERT_NOK_WITH_MSG(
            IndexManifestFileHandler::Write(previous_manifest, new_entries,
                                            BucketMode::BUCKET_UNAWARE, index_manifest_file.get()),
            "Trying to add a second deletion vector for data file data-0.orc");
    }
    {
        // adding an index file the manifest already holds
        std::vector<IndexManifestEntry> new_entries = {
            MakeDvEntry(FileKind::Add(), partition, /*bucket=*/0, "dv-0", {"data-1.orc"}, 1)};

        ASSERT_NOK_WITH_MSG(
            IndexManifestFileHandler::Write(previous_manifest, new_entries,
                                            BucketMode::BUCKET_UNAWARE, index_manifest_file.get()),
            "Trying to add deletion vector index file dv-0 which is already added.");
    }
    {
        // deleting an index file the manifest does not hold
        std::vector<IndexManifestEntry> new_entries = {
            MakeDvEntry(FileKind::Delete(), partition, /*bucket=*/0, "dv-1", {"data-1.orc"}, 1)};

        ASSERT_NOK_WITH_MSG(
            IndexManifestFileHandler::Write(previous_manifest, new_entries,
                                            BucketMode::BUCKET_UNAWARE, index_manifest_file.get()),
            "Trying to delete deletion vector index file dv-1 which does not exist.");
    }
    {
        // deleting an index file the manifest does hold, but under the data files of another
        // one: the vector of data-1.orc is not there to drop, and dropping dv-0 silently would
        // bring the deleted rows of data-0.orc back
        std::vector<IndexManifestEntry> new_entries = {
            MakeDvEntry(FileKind::Delete(), partition, /*bucket=*/0, "dv-0", {"data-1.orc"}, 1)};

        ASSERT_NOK_WITH_MSG(
            IndexManifestFileHandler::Write(previous_manifest, new_entries,
                                            BucketMode::BUCKET_UNAWARE, index_manifest_file.get()),
            "Trying to delete the deletion vector of data file data-1.orc, which does not exist.");
    }
}

}  // namespace paimon::test
