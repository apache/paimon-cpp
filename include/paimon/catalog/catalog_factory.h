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
#include "paimon/visibility.h"

namespace paimon {

class Catalog;
class FileSystem;

/// A factory for creating `Catalog` instances.
///
/// Register an implementation with `REGISTER_PAIMON_FACTORY` so `Catalog::Create` can resolve a
/// custom `CatalogOptions::METASTORE` identifier through `FactoryCreator`. `Catalog::Create`
/// lowercases `CatalogOptions::METASTORE` before lookup, so custom factories should register
/// lowercase identifiers.
///
/// @note All factories share one identifier space, so avoid colliding with built-in catalog,
/// file system, format, or index identifiers such as `"filesystem"`, `"rest"`, `"local"`, `"oss"`,
/// `"s3"`, or `"parquet"`.
class PAIMON_EXPORT CatalogFactory : public Factory {
 public:
    ~CatalogFactory() override = default;

    /// Creates a `Catalog` instance from the configuration options and optional file system.
    ///
    /// @param root_path Path to the root directory where the catalog is located, or catalog
    ///                  warehouse/instance identifier.
    /// @param options Configuration options for catalog initialization.
    /// @param file_system Optional caller-supplied file system for file operations.
    /// @param fs_scheme_to_identifier_map Maps a URI scheme (like "oss") to the registered file
    ///                    system identifier that serves it when `file_system` is nullptr.
    /// @return A result containing a unique pointer to a `Catalog` instance, or an error status.
    virtual Result<std::unique_ptr<Catalog>> Create(
        const std::string& root_path, const std::map<std::string, std::string>& options,
        const std::shared_ptr<FileSystem>& file_system = nullptr,
        const std::map<std::string, std::string>& fs_scheme_to_identifier_map = {}) const = 0;

    /// Gets a `Catalog` instance using the factory registered under `identifier`.
    /// @pre Factory is already registered.
    static Result<std::unique_ptr<Catalog>> Get(
        const std::string& identifier, const std::string& root_path,
        const std::map<std::string, std::string>& options,
        const std::shared_ptr<FileSystem>& file_system = nullptr,
        const std::map<std::string, std::string>& fs_scheme_to_identifier_map = {});
};

}  // namespace paimon
