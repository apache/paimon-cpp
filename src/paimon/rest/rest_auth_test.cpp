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

#include "paimon/rest/auth_provider.h"

#include <map>
#include <memory>
#include <string>
#include <utility>

#include "gtest/gtest.h"
#include "paimon/catalog_options.h"
#include "paimon/factories/factory.h"
#include "paimon/factories/factory_creator.h"
#include "paimon/status.h"
#include "paimon/testing/utils/testharness.h"

namespace paimon::test {
namespace {

class TestCustomAuthProvider : public AuthProvider {
 public:
    explicit TestCustomAuthProvider(std::string header_value)
        : header_value_(std::move(header_value)) {}

    Result<std::map<std::string, std::string>> MergeAuthHeader(
        const std::map<std::string, std::string>& base_header,
        const RestAuthParameter& /*parameter*/) const override {
        std::map<std::string, std::string> headers = base_header;
        headers["X-Custom-Auth"] = header_value_;
        return headers;
    }

    bool AllowsRedirects() const override {
        return false;
    }

 private:
    std::string header_value_;
};

class TestCustomAuthFactory : public RestAuthFactory {
 public:
    static constexpr const char kIdentifier[] = "test-custom-auth";

    const char* Identifier() const override {
        return kIdentifier;
    }

    Result<std::unique_ptr<AuthProvider>> Create(
        const std::map<std::string, std::string>& options) const override {
        if (options.count("test.fail") > 0) {
            return Status::Invalid("custom auth failure: " + options.at("test.fail"));
        }
        if (options.count("test.null") > 0) {
            return std::unique_ptr<AuthProvider>(nullptr);
        }
        auto iter = options.find("test.header");
        std::string value = iter != options.end() ? iter->second : "default-secret";
        return std::make_unique<TestCustomAuthProvider>(std::move(value));
    }
};

class NonAuthFactory : public Factory {
 public:
    const char* Identifier() const override {
        return "test-non-auth-factory";
    }
};

}  // namespace

REGISTER_PAIMON_FACTORY(TestCustomAuthFactory);

TEST(RestAuthFactoryTest, BuiltinBearProviderDispatchesViaFactory) {
    const std::map<std::string, std::string> options = {
        {CatalogOptions::TOKEN_PROVIDER, "BEAR"},
        {CatalogOptions::TOKEN, "my-token"},
    };
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<AuthProvider> provider, AuthProvider::Create(options));
    ASSERT_TRUE(provider->AllowsRedirects());

    RestAuthParameter param = RestAuthParameter::Create("GET", "/v1/config", {}, "");
    ASSERT_OK_AND_ASSIGN(std::map<std::string, std::string> headers,
                         provider->MergeAuthHeader({{"Accept", "application/json"}}, param));
    ASSERT_EQ("Bearer my-token", headers.at("Authorization"));
    ASSERT_EQ("application/json", headers.at("Accept"));

    ASSERT_NOK_WITH_MSG(RestAuthFactory::Get("bear", {}).status(),
                        "option 'token' must be configured for the bear token provider");
}

TEST(RestAuthFactoryTest, CustomAuthFactoryDispatchesThroughCreateAndGet) {
    const std::map<std::string, std::string> options = {
        {CatalogOptions::TOKEN_PROVIDER, "Test-Custom-Auth"},
        {"test.header", "custom-value"},
    };
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<AuthProvider> by_create, AuthProvider::Create(options));
    ASSERT_FALSE(by_create->AllowsRedirects());

    RestAuthParameter param = RestAuthParameter::Create("POST", "/v1/tables", {}, "{}");
    ASSERT_OK_AND_ASSIGN(std::map<std::string, std::string> headers,
                         by_create->MergeAuthHeader({}, param));
    ASSERT_EQ("custom-value", headers.at("X-Custom-Auth"));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<AuthProvider> by_get,
                         RestAuthFactory::Get(TestCustomAuthFactory::kIdentifier, {}));
    ASSERT_OK_AND_ASSIGN(std::map<std::string, std::string> default_headers,
                         by_get->MergeAuthHeader({}, param));
    ASSERT_EQ("default-secret", default_headers.at("X-Custom-Auth"));
}

TEST(RestAuthFactoryTest, ErrorHandling) {
    ASSERT_NOK_WITH_MSG(AuthProvider::Create({}).status(),
                        "'token.provider' must be configured for the rest catalog");

    Status unknown = RestAuthFactory::Get("nonexistent-auth-provider", {}).status();
    ASSERT_TRUE(unknown.IsNotImplemented());
    ASSERT_NE(std::string::npos, unknown.ToString().find("unsupported token provider"));

    FactoryCreator* creator = FactoryCreator::GetInstance();
    creator->Register("test-non-auth-factory", new NonAuthFactory());
    ASSERT_NOK_WITH_MSG(
        RestAuthFactory::Get("test-non-auth-factory", {}).status(),
        "Failed to cast REST auth factory with identifier 'test-non-auth-factory'.");
    creator->TEST_Unregister("test-non-auth-factory");

    ASSERT_NOK_WITH_MSG(
        RestAuthFactory::Get(TestCustomAuthFactory::kIdentifier, {{"test.fail", "bad-config"}})
            .status(),
        "custom auth failure: bad-config");

    ASSERT_NOK_WITH_MSG(
        RestAuthFactory::Get(TestCustomAuthFactory::kIdentifier, {{"test.null", "1"}}).status(),
        "created a null auth provider");
}

}  // namespace paimon::test
