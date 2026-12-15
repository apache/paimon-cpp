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

#pragma once

#include <map>
#include <memory>
#include <string>

#include "paimon/factories/factory.h"
#include "paimon/result.h"
#include "paimon/status.h"
#include "paimon/visibility.h"

namespace paimon {

/// Input of one REST request signature.
struct PAIMON_EXPORT RestAuthParameter {
    std::string method;
    std::string resource_path;
    /// Query parameters with url-encoded values.
    std::map<std::string, std::string> parameters;
    /// Request body, empty when the request carries none.
    std::string data;

    /// Builds the parameter of one request. `query_params` are stored url-encoded, since
    /// a signing provider signs the query string as it is sent; building the parameter
    /// only through here keeps a request from being signed over unencoded values.
    static RestAuthParameter Create(const std::string& method, const std::string& resource_path,
                                    const std::map<std::string, std::string>& query_params,
                                    const std::string& data);
};

/// Generates authentication headers for REST catalog requests.
class PAIMON_EXPORT AuthProvider {
 public:
    virtual ~AuthProvider() = default;

    /// Returns `base_header` merged with the authentication headers of this provider.
    virtual Result<std::map<std::string, std::string>> MergeAuthHeader(
        const std::map<std::string, std::string>& base_header,
        const RestAuthParameter& parameter) const = 0;

    /// Whether the transport may follow a redirect without regenerating auth headers.
    virtual bool AllowsRedirects() const {
        return true;
    }

    /// Creates the provider configured by `CatalogOptions::TOKEN_PROVIDER`.
    static Result<std::unique_ptr<AuthProvider>> Create(
        const std::map<std::string, std::string>& options);
};

/// A factory for creating REST `AuthProvider` instances.
///
/// Register an implementation with `REGISTER_PAIMON_FACTORY` so `AuthProvider::Create` can resolve
/// a custom `CatalogOptions::TOKEN_PROVIDER` identifier through `FactoryCreator`.
/// `AuthProvider::Create` lowercases `CatalogOptions::TOKEN_PROVIDER` before lookup, so custom
/// factories should register lowercase identifiers.
///
/// @note All factories share one identifier space, so avoid colliding with built-in catalog,
/// file system, format, index, or auth identifiers such as `"bear"`, `"dlf"`, `"filesystem"`,
/// `"rest"`, `"local"`, `"oss"`, `"s3"`, or `"parquet"`.
class PAIMON_EXPORT RestAuthFactory : public Factory {
 public:
    ~RestAuthFactory() override = default;

    /// Creates an `AuthProvider` instance from REST catalog configuration options.
    virtual Result<std::unique_ptr<AuthProvider>> Create(
        const std::map<std::string, std::string>& options) const = 0;

    /// Gets an `AuthProvider` instance using the factory registered under `identifier`.
    /// @pre Factory is already registered.
    static Result<std::unique_ptr<AuthProvider>> Get(
        const std::string& identifier, const std::map<std::string, std::string>& options);
};

}  // namespace paimon
