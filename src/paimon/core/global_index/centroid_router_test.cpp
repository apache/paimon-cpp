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

#include "paimon/core/global_index/centroid_router.h"

#ifdef PAIMON_ENABLE_LUMINA
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "gtest/gtest.h"
#include "paimon/commit_message.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/core/global_index/global_index_file_manager.h"
#include "paimon/core/index/index_file_meta.h"
#include "paimon/core/table/sink/commit_message_impl.h"
#include "paimon/fs/local/local_file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/vector_search.h"
#include "paimon/testing/mock/mock_index_path_factory.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {

TEST(CentroidRouterTest, TestFindNearestCentroidsWithJavaRouter) {
    const auto path =
        PathUtil::JoinPath(GetDataDir(), "parquet/centroid_vector.db/centroid_vector");
    auto pool = GetDefaultPool();
    auto fs = std::make_shared<LocalFileSystem>();
    std::string bytes;
    ASSERT_OK(fs->ReadFile(PathUtil::JoinPath(path, "commit_messages/commit_messages-01"), &bytes));
    ASSERT_OK_AND_ASSIGN(
        auto message, CommitMessage::Deserialize(/*version=*/14, bytes.data(), bytes.size(), pool));
    auto router_message = std::dynamic_pointer_cast<CommitMessageImpl>(message);
    ASSERT_TRUE(router_message);
    const auto& files = router_message->GetNewFilesIncrement().NewIndexFiles();
    ASSERT_EQ(files.size(), 1u);
    auto paths = std::make_shared<MockIndexPathFactory>(PathUtil::JoinPath(path, "index"));
    GlobalIndexFileManager manager(fs, paths, /*checkpoint_path_factory=*/nullptr);
    ASSERT_OK_AND_ASSIGN(auto router,
                         CentroidRouter::Create(manager, files.front(), "embedding", pool));

    // Row filters and the result limit do not restrict centroid selection.
    VectorSearch search("embedding", /*limit=*/1, {2, 1}, [](int64_t) { return false; }, nullptr,
                        std::nullopt, {});
    ASSERT_OK_AND_ASSIGN(auto nearest, router->FindNearestCentroids(search, /*nprobe=*/1));
    ASSERT_EQ(nearest, std::vector<int32_t>({3}));
    ASSERT_OK_AND_ASSIGN(auto pair, router->FindNearestCentroids(search, /*nprobe=*/2));
    ASSERT_EQ(pair, std::vector<int32_t>({2, 3}));
    ASSERT_OK_AND_ASSIGN(auto all, router->FindNearestCentroids(search, /*nprobe=*/8));
    ASSERT_EQ(all, std::vector<int32_t>({0, 1, 2, 3}));

    // Centroid 1 exists in the model even though the fixture has no rows assigned to it.
    search.query = {10, 10};
    ASSERT_OK_AND_ASSIGN(auto empty_centroid, router->FindNearestCentroids(search, /*nprobe=*/1));
    ASSERT_EQ(empty_centroid, std::vector<int32_t>({1}));
}

}  // namespace paimon::test
#endif  // PAIMON_ENABLE_LUMINA
