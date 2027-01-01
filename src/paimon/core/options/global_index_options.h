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

#pragma once

#include <map>
#include <string>
#include <vector>

#include "paimon/common/utils/linked_hash_map.h"
#include "paimon/result.h"

namespace paimon {

/// Resolves global index column declarations and field-scoped options across index types and table
/// modes, mirroring Java `CoreOptions` global index option helpers.
class GlobalIndexOptions {
 public:
    /// Resolves configured columns for `type`, checking `global-index.<type>.index-columns`, then
    /// `global-index.<type>.index-column`, then `pk-<type>.index.columns`.
    static std::vector<std::string> IndexColumns(const std::map<std::string, std::string>& options,
                                                 const std::string& type);

    /// Returns the active column declaration option key for `type`, defaulting to
    /// `global-index.<type>.index-columns`.
    static std::string IndexColumnsOptionKey(const std::map<std::string, std::string>& options,
                                             const std::string& type);

    /// Parses a field-scoped JSON option object for `type` into an insertion-ordered map.
    /// Rejects non-object JSON, unescaped NUL bytes, and null option values.
    static Result<LinkedHashMap<std::string, std::string>> ParseIndexOptions(
        const std::string& serialized, const std::string& option_key, const std::string& type);

    /// Resolves implementation defaults and field-scoped overrides for `type` and `column`.
    /// Shared `fields.<column>.index-options` takes precedence over legacy
    /// `fields.<column>.pk-<family>.index.options`.
    static Result<std::map<std::string, std::string>> ResolveIndexOptions(
        const std::map<std::string, std::string>& table_options, const std::string& type,
        const std::string& column);

    /// Resolves the effective `full-text.*` option map for `column`.
    static Result<std::map<std::string, std::string>> FullTextIndexOptions(
        const std::map<std::string, std::string>& table_options, const std::string& column);
};

}  // namespace paimon
