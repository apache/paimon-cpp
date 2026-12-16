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

#include "paimon/factories/factory_creator.h"

#include <algorithm>
#include <atomic>
#include <memory>
#include <new>
#include <thread>
#include <vector>

#include "gtest/gtest.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/factories/factory.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {

class MockFactory : public Factory {
 public:
    explicit MockFactory(const std::string& name, const std::string& id = "mock")
        : name_(name), id_(id) {}
    const char* Identifier() const override {
        return id_.c_str();
    }
    std::string GetName() const {
        return name_;
    }

 private:
    std::string name_;
    std::string id_;
};

class FactoryCreatorTest : public ::testing::Test {
 protected:
    void SetUp() override {
        factory_creator_ = FactoryCreator::GetInstance();
    }

    void TearDown() override {
        factory_creator_->~FactoryCreator();
        new (factory_creator_) FactoryCreator();
    }

    FactoryCreator* factory_creator_;
};

TEST_F(FactoryCreatorTest, RegisterAndCreateFactory) {
    auto factory1 = new MockFactory("Factory1");
    auto factory2 = new MockFactory("Factory2");

    factory_creator_->Register("type1", factory1);
    factory_creator_->Register("type2", factory2);

    Factory* created_factory1 = factory_creator_->Create("type1");
    Factory* created_factory2 = factory_creator_->Create("type2");

    ASSERT_NE(created_factory1, nullptr);
    ASSERT_NE(created_factory2, nullptr);

    EXPECT_EQ(checked_cast<MockFactory*>(created_factory1)->GetName(), "Factory1");
    EXPECT_EQ(checked_cast<MockFactory*>(created_factory2)->GetName(), "Factory2");
}

TEST_F(FactoryCreatorTest, GetRegisteredType) {
    auto factory1 = new MockFactory("Factory1");
    auto factory2 = new MockFactory("Factory2");

    factory_creator_->Register("type1", factory1);
    factory_creator_->Register("type2", factory2);

    std::vector<std::string> registered_types = factory_creator_->GetRegisteredType();
    EXPECT_EQ(registered_types.size(), 2);
    EXPECT_NE(std::find(registered_types.begin(), registered_types.end(), "type1"),
              registered_types.end());
    EXPECT_NE(std::find(registered_types.begin(), registered_types.end(), "type2"),
              registered_types.end());
}

TEST_F(FactoryCreatorTest, CreateNonExistentFactory) {
    Factory* created_factory = factory_creator_->Create("nonexistent");
    EXPECT_EQ(created_factory, nullptr);
}

TEST_F(FactoryCreatorTest, ResolveFallsBackToLinkedFactoriesWithoutLoader) {
    auto* linked = new MockFactory("Linked", "linked");
    factory_creator_->Register("linked", linked);

    ASSERT_OK_AND_ASSIGN(Factory * resolved, factory_creator_->Resolve("catalog", "linked"));
    EXPECT_EQ(resolved, linked);

    ASSERT_OK_AND_ASSIGN(Factory * missing, factory_creator_->Resolve("catalog", "missing"));
    EXPECT_EQ(missing, nullptr);
}

TEST_F(FactoryCreatorTest, InstallLoaderValidationAndReset) {
    ASSERT_NOK(factory_creator_->InstallLoader(nullptr));

    auto dummy_loader = [](const std::string& /*kind*/,
                           const std::string& /*id*/) -> Result<FactoryCreator::Factories> {
        return FactoryCreator::Factories{};
    };
    ASSERT_OK(factory_creator_->InstallLoader(dummy_loader));
    ASSERT_NOK(factory_creator_->InstallLoader(dummy_loader));

    factory_creator_->TEST_ResetLoader();
    ASSERT_OK(factory_creator_->InstallLoader(dummy_loader));
}

TEST_F(FactoryCreatorTest, ResolvesByKindOutsideRegistryLockAndSupportsMultiKindProvider) {
    int loads = 0;
    ASSERT_OK(factory_creator_->InstallLoader(
        [&](const std::string& kind, const std::string& id) -> Result<FactoryCreator::Factories> {
            ++loads;
            // Loader runs outside the registry mutex and rejects re-entrant Resolve().
            EXPECT_EQ(factory_creator_->Create(id), nullptr);
            EXPECT_FALSE(factory_creator_->Resolve(kind, id).ok());

            if (loads == 1) {
                // Duplicate (kind, id) within a single batch is rejected.
                auto dup = std::make_shared<MockFactory>("dup", id);
                return FactoryCreator::Factories{{kind, dup}, {kind, dup}};
            }
            if (id == "multi") {
                // One provider module can supply multiple kinds sharing the same identifier.
                return FactoryCreator::Factories{
                    {"file-index", std::make_shared<MockFactory>("file-idx", "multi")},
                    {"global-index", std::make_shared<MockFactory>("global-idx", "multi")},
                    {"realtime-index", std::make_shared<MockFactory>("rt-idx", "multi")},
                };
            }
            return FactoryCreator::Factories{{kind, std::make_shared<MockFactory>(kind, id)}};
        }));

    ASSERT_NOK_WITH_MSG(factory_creator_->Resolve("catalog", "mock").status(),
                        "invalid or duplicate provider factory");

    ASSERT_OK_AND_ASSIGN(Factory * catalog_mock, factory_creator_->Resolve("catalog", "mock"));
    ASSERT_OK_AND_ASSIGN(Factory * catalog_mock_cached,
                         factory_creator_->Resolve("catalog", "mock"));
    EXPECT_EQ(catalog_mock, catalog_mock_cached);

    ASSERT_OK_AND_ASSIGN(Factory * format_mock, factory_creator_->Resolve("format", "mock"));
    EXPECT_NE(catalog_mock, format_mock);
    EXPECT_EQ(checked_cast<MockFactory*>(catalog_mock)->GetName(), "catalog");
    EXPECT_EQ(checked_cast<MockFactory*>(format_mock)->GetName(), "format");

    ASSERT_OK_AND_ASSIGN(Factory * file_idx, factory_creator_->Resolve("file-index", "multi"));
    ASSERT_OK_AND_ASSIGN(Factory * global_idx, factory_creator_->Resolve("global-index", "multi"));
    ASSERT_OK_AND_ASSIGN(Factory * rt_idx, factory_creator_->Resolve("realtime-index", "multi"));
    EXPECT_EQ(checked_cast<MockFactory*>(file_idx)->GetName(), "file-idx");
    EXPECT_EQ(checked_cast<MockFactory*>(global_idx)->GetName(), "global-idx");
    EXPECT_EQ(checked_cast<MockFactory*>(rt_idx)->GetName(), "rt-idx");
    EXPECT_EQ(loads, 4);

    EXPECT_EQ(factory_creator_->GetRegisteredType(), (std::vector<std::string>{"mock", "multi"}));
}

TEST_F(FactoryCreatorTest, RejectsMissingRequestedFactoryAndConflicts) {
    factory_creator_->Register("linked-id", new MockFactory("linked", "linked-id"));

    ASSERT_OK(factory_creator_->InstallLoader(
        [](const std::string& kind, const std::string& id) -> Result<FactoryCreator::Factories> {
            if (id == "missing-requested") {
                return FactoryCreator::Factories{
                    {kind, std::make_shared<MockFactory>("other", "other-id")}};
            }
            if (id == "conflicts-linked") {
                return FactoryCreator::Factories{
                    {kind, std::make_shared<MockFactory>("req", id)},
                    {kind, std::make_shared<MockFactory>("clash", "linked-id")}};
            }
            return Status::Invalid("unexpected");
        }));

    ASSERT_NOK_WITH_MSG(factory_creator_->Resolve("catalog", "missing-requested").status(),
                        "provider did not supply the requested factory");
    ASSERT_NOK_WITH_MSG(factory_creator_->Resolve("catalog", "conflicts-linked").status(),
                        "provider conflicts with a registered factory");
}

TEST_F(FactoryCreatorTest, ConcurrentResolveLoadsOnce) {
    std::atomic<int> loads{0};
    ASSERT_OK(factory_creator_->InstallLoader(
        [&](const std::string& kind, const std::string& id) -> Result<FactoryCreator::Factories> {
            ++loads;
            return FactoryCreator::Factories{{kind, std::make_shared<MockFactory>(kind, id)}};
        }));

    constexpr int kThreads = 8;
    std::vector<std::thread> threads;
    std::vector<Factory*> results(kThreads, nullptr);
    threads.reserve(kThreads);
    for (int i = 0; i < kThreads; ++i) {
        threads.emplace_back([&, i]() {
            auto resolved = factory_creator_->Resolve("filesystem", "concurrent-fs");
            ASSERT_OK(resolved.status());
            results[i] = resolved.value();
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_EQ(loads.load(), 1);
    for (int i = 1; i < kThreads; ++i) {
        EXPECT_EQ(results[i], results[0]);
    }
}

}  // namespace paimon::test
