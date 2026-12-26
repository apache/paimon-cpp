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
#include "paimon/common/global_index/wrap/file_index_reader_wrapper.h"

#include <memory>
#include <vector>

#include "gtest/gtest.h"
#include "paimon/file_index/file_index_result.h"
#include "paimon/global_index/bitmap_global_index_result.h"
#include "paimon/global_index/global_index_result.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {

TEST(FileIndexReaderWrapperTest, TestToGlobalIndexResult) {
    auto check_result = [](const std::shared_ptr<GlobalIndexResult>& result,
                           const std::vector<int64_t>& expected) {
        auto typed_result = std::dynamic_pointer_cast<BitmapGlobalIndexResult>(result);
        ASSERT_TRUE(typed_result);
        ASSERT_OK_AND_ASSIGN(const RoaringBitmap64* bitmap, typed_result->GetBitmap());
        ASSERT_TRUE(bitmap);
        ASSERT_EQ(*(typed_result->GetBitmap().value()), RoaringBitmap64::From(expected))
            << "result=" << (typed_result->GetBitmap().value())->ToString()
            << ", expected=" << RoaringBitmap64::From(expected).ToString();
    };

    {
        ASSERT_OK_AND_ASSIGN(auto global_result, FileIndexReaderWrapper::ToGlobalIndexResult(
                                                     FileIndexResult::Remain()));
        ASSERT_FALSE(global_result);
    }
    {
        ASSERT_OK_AND_ASSIGN(auto global_result,
                             FileIndexReaderWrapper::ToGlobalIndexResult(FileIndexResult::Skip()));
        ASSERT_TRUE(global_result->IsExact());
        check_result(global_result, {});
    }
    {
        int32_t supplier_calls = 0;
        auto bitmap_supplier = [&supplier_calls]() -> Result<RoaringBitmap32> {
            ++supplier_calls;
            return RoaringBitmap32::From({1, 4, 2147483647});
        };
        auto file_result = std::make_shared<BitmapIndexResult>(bitmap_supplier, /*is_exact=*/false);
        ASSERT_OK_AND_ASSIGN(auto global_result,
                             FileIndexReaderWrapper::ToGlobalIndexResult(file_result));
        ASSERT_EQ(supplier_calls, 1);
        std::weak_ptr<BitmapIndexResult> weak_file_result = file_result;
        file_result.reset();
        ASSERT_TRUE(weak_file_result.expired());
        ASSERT_FALSE(global_result->IsExact());
        check_result(global_result, {1l, 4l, 2147483647l});
    }
    {
        auto exact_file_result = std::make_shared<BitmapIndexResult>(
            []() -> Result<RoaringBitmap32> { return RoaringBitmap32::From({2, 5}); },
            /*is_exact=*/true);
        ASSERT_OK_AND_ASSIGN(auto global_result,
                             FileIndexReaderWrapper::ToGlobalIndexResult(exact_file_result));
        ASSERT_TRUE(global_result->IsExact());
        check_result(global_result, {2l, 5l});
    }
    {
        class FakeFileIndexResult : public FileIndexResult {
         public:
            FakeFileIndexResult() : FileIndexResult(false) {}

         private:
            Result<bool> IsRemain() const override {
                return true;
            }
            Result<std::shared_ptr<FileIndexResult>> And(
                const std::shared_ptr<FileIndexResult>& other) override {
                return Status::Invalid("FakeFileIndexResult does not support AND");
            }
            Result<std::shared_ptr<FileIndexResult>> Or(
                const std::shared_ptr<FileIndexResult>& other) override {
                return Status::Invalid("FakeFileIndexResult does not support OR");
            }
            std::string ToString() const override {
                return "fake file index result";
            }
        };
        auto file_result = std::make_shared<FakeFileIndexResult>();
        ASSERT_NOK_WITH_MSG(
            FileIndexReaderWrapper::ToGlobalIndexResult(file_result),
            "invalid FileIndexResult, supposed to be Remain or Skip or BitmapIndexResult");
    }
}

}  // namespace paimon::test
