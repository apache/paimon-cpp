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
#include <memory>
#include <optional>

#include "paimon/result.h"
namespace paimon {
class Catalog;
class Identifier;
class Table;
class ScanContext;
class ReadContext;
class WriteContext;
class CommitContext;
struct TableRegistrationMetadata;
/// Compatibility loading for the existing static operator factories.
class TableFactory {
 public:
    TableFactory() = delete;
    ~TableFactory() = delete;

    static Result<std::shared_ptr<Table>> Create(const ScanContext* context);
    static Result<std::shared_ptr<Table>> Create(const ReadContext* context);
    static Result<std::shared_ptr<Table>> Create(const WriteContext* context);
    static Result<std::shared_ptr<Table>> Create(const CommitContext* context);

 private:
    static void AttachPrefetchedRegistrationMetadata(
        const std::shared_ptr<Table>& table, const std::shared_ptr<Catalog>& catalog,
        const std::optional<Identifier>& catalog_identifier,
        const std::optional<TableRegistrationMetadata>& registration_metadata);
};
}  // namespace paimon
