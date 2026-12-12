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

#include "paimon/catalog/catalog_factory.h"

#include <map>
#include <memory>
#include <string>

#include "arrow/api.h"
#include "gtest/gtest.h"
#include "paimon/catalog/catalog.h"
#include "paimon/catalog/identifier.h"
#include "paimon/catalog_options.h"
#include "paimon/common/catalog/catalog_context.h"
#include "paimon/core/operation/internal_read_context.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/defs.h"
#include "paimon/fs/local/local_file_system_factory.h"
#include "paimon/read_context.h"
#include "paimon/status.h"
#include "paimon/testing/mock/mock_catalog.h"
#include "paimon/testing/mock/mock_file_system.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {
namespace {

class TestCustomCatalog : public MockVersionManagedCatalog {
 public:
    TestCustomCatalog(std::string root_path, std::map<std::string, std::string> options,
                      std::shared_ptr<FileSystem> file_system,
                      std::map<std::string, std::string> fs_scheme_to_identifier_map)
        : root_path_(std::move(root_path)),
          fs_scheme_to_identifier_map_(std::move(fs_scheme_to_identifier_map)) {
        SetOptions(options);
        SetFileSystem(file_system);
    }

    std::string GetRootPath() const override {
        return root_path_;
    }

    const std::map<std::string, std::string>& GetSchemeMap() const {
        return fs_scheme_to_identifier_map_;
    }

 private:
    std::string root_path_;
    std::map<std::string, std::string> fs_scheme_to_identifier_map_;
};

class TestCatalogFactory : public CatalogFactory {
 public:
    static const char IDENTIFIER[];

    const char* Identifier() const override {
        return IDENTIFIER;
    }

    Result<std::unique_ptr<Catalog>> Create(
        const std::string& root_path, const std::map<std::string, std::string>& options,
        const std::shared_ptr<FileSystem>& file_system,
        const std::map<std::string, std::string>& fs_scheme_to_identifier_map) const override {
        if (options.count("test.fail") > 0) {
            return Status::Invalid("custom catalog failure: " + options.at("test.fail"));
        }
        if (options.count("test.null") > 0) {
            return std::unique_ptr<Catalog>(nullptr);
        }
        return std::make_unique<TestCustomCatalog>(root_path, options, file_system,
                                                   fs_scheme_to_identifier_map);
    }
};

const char TestCatalogFactory::IDENTIFIER[] = "test-custom-catalog";

}  // namespace

REGISTER_PAIMON_FACTORY(TestCatalogFactory);

TEST(CatalogFactoryTest, TestBuiltinFilesystemCatalog) {
    const std::map<std::string, std::string> options = {{Options::FILE_SYSTEM, "local"}};
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<Catalog> by_get,
        CatalogFactory::Get("filesystem", "/tmp/wh", options, /*file_system=*/nullptr,
                            /*fs_scheme_to_identifier_map=*/{}));
    ASSERT_EQ(by_get->GetRootPath(), "/tmp/wh");

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> by_default, Catalog::Create("/tmp/wh", options));
    ASSERT_EQ(by_default->GetRootPath(), "/tmp/wh");

    std::map<std::string, std::string> mixed_case_options = options;
    mixed_case_options[CatalogOptions::METASTORE] = "FileSystem";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> by_mixed_case,
                         Catalog::Create("/tmp/wh", mixed_case_options));
    ASSERT_EQ(by_mixed_case->GetRootPath(), "/tmp/wh");
}

TEST(CatalogFactoryTest, FileSystemCatalogDoesNotLoadTableFormat) {
    auto fs = std::make_shared<MockFileSystem>();
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<Catalog> catalog,
        CatalogFactory::Get("filesystem", "/tmp/wh", {{Options::FILE_FORMAT, "missing_format"}}, fs,
                            /*fs_scheme_to_identifier_map=*/{}));
    ASSERT_EQ(fs, catalog->GetFileSystem());
}

TEST(CatalogFactoryTest, TestCustomCatalogFactoryDispatch) {
    auto custom_fs = std::make_shared<MockFileSystem>();
    const std::map<std::string, std::string> scheme_map = {{"oss", "local"}, {"s3", "mock_fs"}};
    const std::map<std::string, std::string> direct_options = {{"custom.key", "custom.val"}};

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> direct_catalog,
                         CatalogFactory::Get(TestCatalogFactory::IDENTIFIER, "custom://root",
                                             direct_options, custom_fs, scheme_map));
    auto* typed_direct = dynamic_cast<TestCustomCatalog*>(direct_catalog.get());
    ASSERT_NE(typed_direct, nullptr);
    ASSERT_EQ(typed_direct->GetRootPath(), "custom://root");
    ASSERT_EQ(typed_direct->GetFileSystem(), custom_fs);
    ASSERT_EQ(typed_direct->GetOptions(), direct_options);
    ASSERT_EQ(typed_direct->GetSchemeMap(), scheme_map);

    const std::map<std::string, std::string> mixed_options = {
        {CatalogOptions::METASTORE, "Test-Custom-Catalog"}, {"custom.key", "custom.val"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> dispatched_catalog,
                         Catalog::Create("custom://root", mixed_options, custom_fs, scheme_map));
    auto* typed_dispatched = dynamic_cast<TestCustomCatalog*>(dispatched_catalog.get());
    ASSERT_NE(typed_dispatched, nullptr);
    ASSERT_EQ(typed_dispatched->GetRootPath(), "custom://root");
    ASSERT_EQ(typed_dispatched->GetFileSystem(), custom_fs);
    ASSERT_EQ(typed_dispatched->GetOptions(), mixed_options);
    ASSERT_EQ(typed_dispatched->GetSchemeMap(), scheme_map);
}

TEST(CatalogFactoryTest, TestUnregisteredIdentifier) {
    ASSERT_NOK_WITH_MSG(CatalogFactory::Get("no-such-catalog", "/tmp/wh", {},
                                            /*file_system=*/nullptr,
                                            /*fs_scheme_to_identifier_map=*/{}),
                        "unsupported metastore");
    ASSERT_NOK_WITH_MSG(
        Catalog::Create("/tmp/wh", {{CatalogOptions::METASTORE, "no-such-catalog"}}),
        "unsupported metastore");
}

TEST(CatalogFactoryTest, TestIdentifierOfAnotherFactoryKind) {
    // All factories share one identifier space, so naming another factory kind must fail cleanly.
    ASSERT_NOK_WITH_MSG(CatalogFactory::Get(LocalFileSystemFactory::IDENTIFIER, "/tmp/wh", {},
                                            /*file_system=*/nullptr,
                                            /*fs_scheme_to_identifier_map=*/{}),
                        "Failed to cast catalog factory");
    ASSERT_NOK_WITH_MSG(Catalog::Create("/tmp/wh", {{CatalogOptions::METASTORE,
                                                     LocalFileSystemFactory::IDENTIFIER}}),
                        "Failed to cast catalog factory");
}

TEST(CatalogFactoryTest, TestPropagatesFactoryFailure) {
    const std::map<std::string, std::string> options = {
        {CatalogOptions::METASTORE, TestCatalogFactory::IDENTIFIER}, {"test.fail", "boom"}};
    ASSERT_NOK_WITH_MSG(Catalog::Create("/tmp/wh", options), "custom catalog failure: boom");
}

TEST(CatalogFactoryTest, TestRejectsNullCatalog) {
    const std::map<std::string, std::string> options = {
        {CatalogOptions::METASTORE, TestCatalogFactory::IDENTIFIER}, {"test.null", "1"}};
    ASSERT_NOK_WITH_MSG(Catalog::Create("/tmp/wh", options), "created a null catalog");
}

#ifndef PAIMON_ENABLE_REST
TEST(CatalogFactoryTest, TestRestDisabledError) {
    Status status = Catalog::Create("/tmp/wh", {{CatalogOptions::METASTORE, "rest"}}).status();
    ASSERT_TRUE(status.IsNotImplemented()) << status.ToString();
    ASSERT_NOK_WITH_MSG(status, "PAIMON_ENABLE_REST=ON");
}
#endif

TEST(CatalogFactoryTest, TestDependencyCatalogContextPropagatesCustomMetastore) {
    const std::map<std::string, std::string> catalog_options = {
        {CatalogOptions::METASTORE, TestCatalogFactory::IDENTIFIER},
        {"catalog.custom", "from-catalog"}};
    const std::map<std::string, std::string> table_options = {
        {Options::FILE_FORMAT, "orc"}, {Options::BUCKET, "-1"}, {Options::FILE_SYSTEM, "local"}};
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TableSchema> table_schema,
        TableSchema::Create(0, arrow::schema({arrow::field("id", arrow::int32())}),
                            /*partition_keys=*/{}, /*primary_keys=*/{}, table_options));
    std::shared_ptr<TableSchema> shared_schema(std::move(table_schema));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> unique_catalog,
                         Catalog::Create("custom://root", catalog_options,
                                         std::make_shared<MockFileSystem>(), {{"oss", "local"}}));
    std::shared_ptr<Catalog> catalog(std::move(unique_catalog));

    ReadContextBuilder builder("oss://bucket/custom/table");
    builder.WithCatalog(catalog, Identifier("db1", "tbl1")).AddOption("read.custom", "from-read");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> read_context, builder.Finish());
    std::shared_ptr<ReadContext> shared_read_context(std::move(read_context));

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<InternalReadContext> internal_context,
        InternalReadContext::Create(shared_read_context, shared_schema, table_options));
    std::shared_ptr<CatalogContext> dependency_context =
        internal_context->CreateDependencyCatalogContext();

    ASSERT_EQ(dependency_context->root_path, "custom://root");
    ASSERT_EQ(dependency_context->options.at(CatalogOptions::METASTORE),
              TestCatalogFactory::IDENTIFIER);
    ASSERT_EQ(dependency_context->options.at("catalog.custom"), "from-catalog");
    ASSERT_EQ(dependency_context->options.at("read.custom"), "from-read");

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<Catalog> dependency_catalog,
        Catalog::Create(dependency_context->root_path, dependency_context->options,
                        /*file_system=*/nullptr, dependency_context->fs_scheme_to_identifier_map));
    auto* typed_dependency = dynamic_cast<TestCustomCatalog*>(dependency_catalog.get());
    ASSERT_NE(typed_dependency, nullptr);
    ASSERT_EQ(typed_dependency->GetRootPath(), "custom://root");
    ASSERT_EQ(typed_dependency->GetFileSystem(), nullptr);
}

}  // namespace paimon::test
