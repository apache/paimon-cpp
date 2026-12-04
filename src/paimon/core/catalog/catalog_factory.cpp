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
#include <utility>

#include "fmt/format.h"
#include "paimon/catalog/catalog.h"
#include "paimon/core/catalog/file_system_catalog.h"
#include "paimon/core/core_options.h"
#include "paimon/factories/factory_creator.h"
#include "paimon/status.h"
#ifdef PAIMON_ENABLE_REST
#include "paimon/rest/rest_catalog.h"
#endif

namespace paimon {
namespace {

class FileSystemCatalogFactory : public CatalogFactory {
 public:
    static constexpr const char kIdentifier[] = "filesystem";

    const char* Identifier() const override {
        return kIdentifier;
    }

    Result<std::unique_ptr<Catalog>> Create(
        const std::string& root_path, const std::map<std::string, std::string>& options,
        const std::shared_ptr<FileSystem>& file_system,
        const std::map<std::string, std::string>& fs_scheme_to_identifier_map) const override {
        PAIMON_ASSIGN_OR_RAISE(
            CoreOptions core_options,
            CoreOptions::FromMap(options, file_system, fs_scheme_to_identifier_map));
        return std::make_unique<FileSystemCatalog>(core_options.GetFileSystem(), root_path,
                                                   options);
    }
};

#ifdef PAIMON_ENABLE_REST
class RestCatalogFactory : public CatalogFactory {
 public:
    static constexpr const char kIdentifier[] = "rest";

    const char* Identifier() const override {
        return kIdentifier;
    }

    Result<std::unique_ptr<Catalog>> Create(
        const std::string& root_path, const std::map<std::string, std::string>& options,
        const std::shared_ptr<FileSystem>& file_system,
        const std::map<std::string, std::string>& fs_scheme_to_identifier_map) const override {
        return RestCatalog::Create(root_path, options, file_system, RestHttpClient::Config(),
                                   fs_scheme_to_identifier_map);
    }
};
#endif

}  // namespace

Result<std::unique_ptr<Catalog>> CatalogFactory::Get(
    const std::string& identifier, const std::string& root_path,
    const std::map<std::string, std::string>& options,
    const std::shared_ptr<FileSystem>& file_system,
    const std::map<std::string, std::string>& fs_scheme_to_identifier_map) {
    FactoryCreator* factory_creator = FactoryCreator::GetInstance();
    if (factory_creator == nullptr) {
        return Status::Invalid("factory creator is null pointer");
    }
    Factory* factory = factory_creator->Create(identifier);
    if (factory == nullptr) {
#ifndef PAIMON_ENABLE_REST
        if (identifier == "rest") {
            return Status::NotImplemented(
                "the rest catalog requires building paimon with PAIMON_ENABLE_REST=ON");
        }
#endif
        return Status::Invalid(fmt::format(
            "unsupported metastore: '{}' (catalog factory not registered)", identifier));
    }
    auto* catalog_factory = dynamic_cast<CatalogFactory*>(factory);
    if (catalog_factory == nullptr) {
        return Status::Invalid(
            fmt::format("Failed to cast catalog factory with identifier '{}'.", identifier));
    }
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<Catalog> catalog,
        catalog_factory->Create(root_path, options, file_system, fs_scheme_to_identifier_map));
    if (catalog == nullptr) {
        return Status::Invalid(
            fmt::format("Catalog factory '{}' created a null catalog.", identifier));
    }
    return catalog;
}

// Keep built-in registration with the lookup entry point for static linking.
REGISTER_PAIMON_FACTORY(FileSystemCatalogFactory);
#ifdef PAIMON_ENABLE_REST
REGISTER_PAIMON_FACTORY(RestCatalogFactory);
#endif

}  // namespace paimon
