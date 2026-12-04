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

#include "paimon/catalog/catalog.h"

#include <string>

#include "paimon/catalog/catalog_factory.h"
#include "paimon/catalog_options.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/core/catalog/catalog_utils.h"
#include "paimon/schema/schema.h"
#include "paimon/table/format/format_table.h"

namespace paimon {

const char Catalog::SYSTEM_DATABASE_NAME[] = "sys";
const char Catalog::SYSTEM_TABLE_SPLITTER[] = "$";
const char Catalog::DB_SUFFIX[] = ".db";
const char Catalog::DB_LOCATION_PROP[] = "location";

Result<std::unique_ptr<Catalog>> Catalog::Create(
    const std::string& root_path, const std::map<std::string, std::string>& options,
    const std::shared_ptr<FileSystem>& file_system,
    const std::map<std::string, std::string>& fs_scheme_to_identifier_map) {
    std::string metastore = "filesystem";
    auto metastore_iter = options.find(CatalogOptions::METASTORE);
    if (metastore_iter != options.end()) {
        // Matched leniently in lower case; the Java catalog factory looks the metastore
        // up by its exact identifier, so only the exact spelling is portable.
        metastore = StringUtils::ToLowerCase(metastore_iter->second);
    }
    return CatalogFactory::Get(metastore, root_path, options, file_system,
                               fs_scheme_to_identifier_map);
}

bool Catalog::SupportsVersionManagement() const {
    return false;
}

Result<std::shared_ptr<FormatTable>> Catalog::GetFormatTable(const Identifier& identifier) const {
    // Refused here rather than in each override, so every catalog rejects a system table the same
    // way and in the same order: the database first, so that an identifier of "sys" is rejected
    // without being parsed as a table name.
    PAIMON_RETURN_NOT_OK(CatalogUtils::CheckNotSystemTable(identifier, "getFormatTable"));
    return LoadFormatTable(identifier);
}

Result<std::shared_ptr<FormatTable>> Catalog::LoadFormatTable(const Identifier& identifier) const {
    // The location and the schema are read separately, and every directory below the location is
    // table content: a catalog that knows better overrides this and says so.
    return CatalogUtils::LoadFormatTableInTwoRequests(*this, identifier,
                                                      /*location_carries_paimon_metadata=*/false);
}

}  // namespace paimon
