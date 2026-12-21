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

#include "paimon/rest/rest_catalog.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/array/concatenate.h"
#include "arrow/c/bridge.h"
#include "arrow/ipc/json_simple.h"
#include "fmt/format.h"
#include "fmt/ranges.h"
#include "gtest/gtest.h"
#include "paimon/catalog/catalog.h"
#include "paimon/catalog/table.h"
#include "paimon/catalog_options.h"
#include "paimon/commit_context.h"
#include "paimon/commit_message.h"
#include "paimon/common/data/generic_row.h"
#include "paimon/common/utils/checked_cast.h"
#include "paimon/common/utils/path_util.h"
#include "paimon/common/utils/string_utils.h"
#include "paimon/core/catalog/commit_lock.h"
#include "paimon/core/catalog/commit_table_request.h"
#include "paimon/core/catalog/query_auth_catalog.h"
#include "paimon/core/catalog/table_query_auth_result.h"
#include "paimon/core/core_options.h"
#include "paimon/core/partition/partition_statistics.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/schema/table_schema.h"
#include "paimon/core/table/file_store_table.h"
#include "paimon/core/table/system/global_system_tables.h"
#include "paimon/core/utils/snapshot_manager.h"
#include "paimon/defs.h"
#include "paimon/file_store_commit.h"
#include "paimon/file_store_write.h"
#include "paimon/fs/file_system.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/read_context.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/record_batch.h"
#include "paimon/rest/mock_rest_server.h"
#include "paimon/rest/rest_api.h"
#include "paimon/scan_context.h"
#include "paimon/schema/schema.h"
#include "paimon/table/format/format_table.h"
#include "paimon/table/source/plan.h"
#include "paimon/table/source/table_read.h"
#include "paimon/table/source/table_scan.h"
#include "paimon/testing/mock/mock_file_system.h"
#include "paimon/testing/utils/read_result_collector.h"
#include "paimon/testing/utils/snapshot_test_helper.h"
#include "paimon/testing/utils/test_helper.h"
#include "paimon/testing/utils/testharness.h"
#include "paimon/write_context.h"

namespace paimon::test {

namespace {

constexpr const char kToken[] = "test-token";
constexpr const char kPrefix[] = "paimon";
constexpr const char kWarehouse[] = "wh1";
// Expiration of the data tokens the mock issues, far enough in the future that they are
// never refreshed within a test.
constexpr int64_t kDataTokenExpiresAtMillis = 4102444800000;

// The in-memory catalog state behind the mock rest server.
struct MockCatalogState {
    struct TableData {
        std::string schema_json;
        int64_t schema_id = 0;
        std::string path;
        std::string id = "1";
        std::map<std::string, std::string> token = {{"fs.oss.accessKeyId", "ak-1"}};
        bool is_external = false;
    };
    std::map<std::string, std::map<std::string, TableData>> databases;
    // Rebinds the table after its next GET response to exercise concurrent drop and recreate.
    std::optional<TableData> recreate_table_after_get;
    // headers of the last request, with lower-cased names
    std::map<std::string, std::string> last_headers;
    // paths the data token endpoint was called at, in order
    std::vector<std::string> token_requests;
    // when set, every request except "/v1/config" fails with this http code
    std::optional<int32_t> force_error_code;
    std::map<std::string, int32_t> table_error_codes;
    // how many times a single table has been fetched, so a caller that needs the path and the
    // schema together can be held to one round trip
    int32_t get_table_requests = 0;
    // how many create-table requests reached the server, so a schema the client should have
    // refused can be shown never to have been sent
    int32_t create_table_requests = 0;
    std::string last_commit_body;
    std::string last_commit_table;
    bool refuse_commit = false;
    int32_t refused_commits_left = 0;
    std::vector<CommitLockRequest> lock_requests;
    std::vector<std::string> lock_tables;
    int32_t contended_acquires = 0;
    int64_t lease_millis = 60000;
    bool lose_on_renew = false;
    int64_t snapshot_delay_millis = 0;
    int64_t get_table_delay_millis = 0;
    std::vector<std::string> table_events;
    bool break_commit_response = false;
    bool commit_response_without_outcome = false;
    bool accept_commit_then_report_unavailable = false;
    int32_t accepted_commit_response_code = 503;
    int32_t commit_requests = 0;
    std::vector<std::string> commit_tables;
    std::optional<std::string> current_snapshot;
    std::map<std::string, std::string> snapshots_by_table;
    bool update_snapshot_on_commit = false;
    bool null_snapshot_response = false;
    std::string last_snapshot_table;
    std::vector<std::string> snapshot_requests;
    std::vector<std::string> auth_filter;
    std::map<std::string, std::string> auth_column_masking;
    std::map<std::string, std::pair<std::vector<std::string>, std::map<std::string, std::string>>>
        auth_rules_by_table;
    std::vector<std::string> auth_requests;
    std::vector<std::string> auth_request_bodies;
    std::vector<int32_t> auth_error_codes;
    // guards all fields above: the handler runs on the server's accept thread while
    // tests seed and inspect the state
    std::mutex mutex;
};

MockRestServer::Response JsonResponse(int32_t code, const std::string& body) {
    MockRestServer::Response response;
    response.code = code;
    response.body = body;
    return response;
}

MockRestServer::Response MockError(int32_t code, const std::string& resource_type,
                                   const std::string& resource_name, const std::string& message) {
    ErrorResponse error(resource_type, resource_name, message, code);
    return JsonResponse(code, error.ToJsonString().value());
}

std::string SnapshotJson(int64_t id) {
    return fmt::format(
        R"({{"version":3,"id":{},"schemaId":0,"baseManifestList":"bml","deltaManifestList":"dml",)"
        R"("commitUser":"user1","commitIdentifier":1,"commitKind":"APPEND","timeMillis":100,)"
        R"("totalRecordCount":10,"deltaRecordCount":1}})",
        id);
}

std::string TableResponseJson(const std::string& name, const MockCatalogState::TableData& table) {
    std::string id_member = table.id.empty() ? "" : fmt::format(R"("id":"{}",)", table.id);
    return fmt::format(R"({{{}"name":"{}","path":"{}","isExternal":{},"schemaId":{},"schema":{},)"
                       R"("owner":"owner1","updatedAt":123}})",
                       id_member, name, table.path, table.is_external, table.schema_id,
                       table.schema_json);
}

// Serves `names` one item per page to exercise the pagination loop of the client.
std::pair<std::vector<std::string>, std::optional<std::string>> PageOf(
    const std::vector<std::string>& names, const MockRestServer::Request& request) {
    size_t index = 0;
    auto token_iter = request.query_params.find(RestApi::kQueryParamPageToken);
    if (token_iter != request.query_params.end()) {
        // A malformed token must not throw: an exception on the accept thread would
        // terminate the test binary.
        index = static_cast<size_t>(
            StringUtils::StringToValue<uint64_t>(token_iter->second).value_or(0));
    }
    std::vector<std::string> page;
    std::optional<std::string> next_page_token;
    if (index < names.size()) {
        page.push_back(names[index]);
        if (index + 1 < names.size()) {
            next_page_token = std::to_string(index + 1);
        }
    }
    return {page, next_page_token};
}

// Implements the subset of the rest catalog protocol used by `RestCatalog` on top of
// `MockCatalogState`.
MockRestServer::Response HandleCatalogRequest(MockCatalogState* state,
                                              const MockRestServer::Request& request) {
    std::lock_guard<std::mutex> lock(state->mutex);
    state->last_headers = request.headers;
    auto auth_iter = request.headers.find("authorization");
    if (auth_iter == request.headers.end() ||
        auth_iter->second != std::string("Bearer ") + kToken) {
        return MockError(401, "", "", "invalid token");
    }
    if (request.path == "/v1/config") {
        auto warehouse_iter = request.query_params.find("warehouse");
        if (warehouse_iter == request.query_params.end() || warehouse_iter->second != kWarehouse) {
            return MockError(400, "", "", "unexpected warehouse");
        }
        ConfigResponse config(
            {{RestApi::kOptionUrlPrefix, kPrefix},
             {"header.x-server-header", "from-config"},
             {"table-default.write-only", "true"},
             {"table-default.bucket", "8"}},
            {{"server-override", "from-server"}, {"header.x-shared-header", "from-config"}});
        return JsonResponse(200, config.ToJsonString().value());
    }
    if (state->force_error_code) {
        return MockError(state->force_error_code.value(), "", "", "injected failure");
    }
    const std::string base = std::string("/v1/") + kPrefix;
    if (!StringUtils::StartsWith(request.path, base)) {
        return MockError(404, "", "", "unknown path " + request.path);
    }
    std::string rest = request.path.substr(base.size());

    if (rest == "/databases") {
        if (request.method == "GET") {
            std::vector<std::string> names;
            for (const auto& [name, tables] : state->databases) {
                names.push_back(name);
            }
            auto [page, next_page_token] = PageOf(names, request);
            ListDatabasesResponse response(page, next_page_token);
            return JsonResponse(200, response.ToJsonString().value());
        }
        if (request.method == "POST") {
            CreateDatabaseRequest create_request("", {});
            if (!RapidJsonUtil::FromJsonString(request.body, &create_request).ok()) {
                return MockError(400, "", "", "bad create database request");
            }
            if (state->databases.count(create_request.GetName()) > 0) {
                return MockError(409, ErrorResponse::kResourceTypeDatabase,
                                 create_request.GetName(), "database already exists");
            }
            state->databases[create_request.GetName()] = {};
            return JsonResponse(200, "");
        }
        return MockError(400, "", "", "unsupported method");
    }

    if (rest == "/tables/rename" && request.method == "POST") {
        RenameTableRequest rename_request("", "", "", "");
        if (!RapidJsonUtil::FromJsonString(request.body, &rename_request).ok()) {
            return MockError(400, "", "", "bad rename table request");
        }
        auto db_iter = state->databases.find(rename_request.GetSourceDatabase());
        if (db_iter == state->databases.end() ||
            db_iter->second.count(rename_request.GetSourceTable()) == 0) {
            return MockError(404, ErrorResponse::kResourceTypeTable,
                             rename_request.GetSourceTable(), "table not found");
        }
        auto& dest_tables = state->databases[rename_request.GetDestinationDatabase()];
        if (dest_tables.count(rename_request.GetDestinationTable()) > 0) {
            return MockError(409, ErrorResponse::kResourceTypeTable,
                             rename_request.GetDestinationTable(), "table already exists");
        }
        dest_tables[rename_request.GetDestinationTable()] =
            db_iter->second[rename_request.GetSourceTable()];
        db_iter->second.erase(rename_request.GetSourceTable());
        return JsonResponse(200, "");
    }

    const std::string databases_prefix = "/databases/";
    if (!StringUtils::StartsWith(rest, databases_prefix)) {
        return MockError(404, "", "", "unknown path " + request.path);
    }
    std::string remainder = rest.substr(databases_prefix.size());
    size_t tables_pos = remainder.find("/tables");

    const std::string auth_suffix = "/auth";
    if (tables_pos != std::string::npos && request.method == "POST" &&
        remainder.size() > auth_suffix.size() && StringUtils::EndsWith(remainder, auth_suffix)) {
        state->auth_requests.push_back(request.path);
        state->auth_request_bodies.push_back(request.body);
        if (!state->auth_error_codes.empty()) {
            const int32_t code = state->auth_error_codes.front();
            state->auth_error_codes.erase(state->auth_error_codes.begin());
            return MockError(code, "", "", "auth failed");
        }
        Result<AuthTableQueryRequest> auth_request =
            AuthTableQueryRequest::FromJsonString(request.body);
        if (!auth_request.ok()) {
            return MockError(400, "", "", auth_request.status().ToString());
        }
        const std::optional<std::vector<std::string>>& select = auth_request.value().GetSelect();
        const std::string tables_infix = "/tables/";
        const size_t table_start = tables_pos + tables_infix.size();
        const std::string table =
            remainder.substr(table_start, remainder.size() - auth_suffix.size() - table_start);
        auto table_rules = state->auth_rules_by_table.find(table);
        const std::vector<std::string>& filter = table_rules != state->auth_rules_by_table.end()
                                                     ? table_rules->second.first
                                                     : state->auth_filter;
        const std::map<std::string, std::string>& masking =
            table_rules != state->auth_rules_by_table.end() ? table_rules->second.second
                                                            : state->auth_column_masking;
        std::map<std::string, std::string> column_masking;
        for (const auto& [column, transform] : masking) {
            if (!select || std::find(select->begin(), select->end(), column) != select->end()) {
                column_masking.emplace(column, transform);
            }
        }
        AuthTableQueryResponse response(filter, column_masking);
        return JsonResponse(200, response.ToJsonString().value());
    }

    const std::string token_suffix = "/token";
    if (tables_pos != std::string::npos && remainder.size() > token_suffix.size() &&
        StringUtils::EndsWith(remainder, token_suffix)) {
        // The mock issues credentials for any table, so that a test can ask for the token
        // of a branch or of a table it did not seed.
        state->token_requests.push_back(request.path);
        std::map<std::string, std::string> credentials = {{"fs.oss.accessKeyId", "ak-1"}};
        auto database = state->databases.find(remainder.substr(0, tables_pos));
        if (database != state->databases.end()) {
            size_t table_start = tables_pos + std::strlen("/tables/");
            std::string table_name =
                remainder.substr(table_start, remainder.size() - table_start - token_suffix.size());
            auto table = database->second.find(table_name);
            if (table != database->second.end()) {
                credentials = table->second.token;
            }
        }
        GetTableTokenResponse token(credentials, kDataTokenExpiresAtMillis);
        return JsonResponse(200, token.ToJsonString().value());
    }

    if (tables_pos == std::string::npos) {
        const std::string& db_name = remainder;
        auto db_iter = state->databases.find(db_name);
        if (request.method == "GET") {
            if (db_iter == state->databases.end()) {
                return MockError(404, ErrorResponse::kResourceTypeDatabase, db_name,
                                 "database not found");
            }
            std::string body = fmt::format(
                R"({{"id":"1","name":"{}","location":"{}/{}.db","options":{{"dbk":"dbv"}}}})",
                db_name, kWarehouse, db_name);
            return JsonResponse(200, body);
        }
        if (request.method == "DELETE") {
            if (db_iter == state->databases.end()) {
                return MockError(404, ErrorResponse::kResourceTypeDatabase, db_name,
                                 "database not found");
            }
            state->databases.erase(db_iter);
            return JsonResponse(200, "");
        }
        return MockError(400, "", "", "unsupported method");
    }

    std::string db_name = remainder.substr(0, tables_pos);
    auto db_iter = state->databases.find(db_name);
    if (db_iter == state->databases.end()) {
        return MockError(404, ErrorResponse::kResourceTypeDatabase, db_name, "database not found");
    }
    auto& tables = db_iter->second;
    std::string table_part = remainder.substr(tables_pos + std::strlen("/tables"));

    if (table_part.empty()) {
        if (request.method == "GET") {
            std::vector<std::string> names;
            for (const auto& [name, table] : tables) {
                names.push_back(name);
            }
            auto [page, next_page_token] = PageOf(names, request);
            ListTablesResponse response(page, next_page_token);
            return JsonResponse(200, response.ToJsonString().value());
        }
        if (request.method == "POST") {
            state->create_table_requests++;
            CreateTableRequest create_request("", "", "");
            if (!RapidJsonUtil::FromJsonString(request.body, &create_request).ok()) {
                return MockError(400, "", "", "bad create table request");
            }
            if (tables.count(create_request.GetTable()) > 0) {
                return MockError(409, ErrorResponse::kResourceTypeTable, create_request.GetTable(),
                                 "table already exists");
            }
            MockCatalogState::TableData table;
            table.schema_json = create_request.GetSchemaJson();
            table.schema_id = 0;
            table.path = fmt::format("{}/{}.db/{}", kWarehouse, db_name, create_request.GetTable());
            tables[create_request.GetTable()] = table;
            return JsonResponse(200, "");
        }
        return MockError(400, "", "", "unsupported method");
    }

    std::string table_name = table_part.substr(1);
    bool list_snapshots = false;
    bool commit_table = false;
    bool load_snapshot = false;
    bool acquire_lock = false;
    bool renew_lock = false;
    const std::string snapshots_suffix = "/snapshots";
    const std::string snapshot_suffix = "/snapshot";
    const std::string commit_suffix = "/commit";
    const std::string acquire_lock_suffix = "/commit-lock";
    const std::string renew_lock_suffix = "/commit-lock/renew";
    if (table_name.size() > renew_lock_suffix.size() &&
        StringUtils::EndsWith(table_name, renew_lock_suffix)) {
        table_name = table_name.substr(0, table_name.size() - renew_lock_suffix.size());
        renew_lock = true;
    } else if (table_name.size() > acquire_lock_suffix.size() &&
               StringUtils::EndsWith(table_name, acquire_lock_suffix)) {
        table_name = table_name.substr(0, table_name.size() - acquire_lock_suffix.size());
        acquire_lock = true;
    } else if (table_name.size() > snapshots_suffix.size() &&
               StringUtils::EndsWith(table_name, snapshots_suffix)) {
        table_name = table_name.substr(0, table_name.size() - snapshots_suffix.size());
        list_snapshots = true;
    } else if (table_name.size() > commit_suffix.size() &&
               StringUtils::EndsWith(table_name, commit_suffix)) {
        table_name = table_name.substr(0, table_name.size() - commit_suffix.size());
        commit_table = true;
    } else if (table_name.size() > snapshot_suffix.size() &&
               StringUtils::EndsWith(table_name, snapshot_suffix)) {
        table_name = table_name.substr(0, table_name.size() - snapshot_suffix.size());
        load_snapshot = true;
    }
    if (auto err_iter = state->table_error_codes.find(table_name);
        err_iter != state->table_error_codes.end()) {
        return MockError(err_iter->second, ErrorResponse::kResourceTypeTable, table_name,
                         "forced table error");
    }
    auto table_iter = tables.find(table_name);
    if (table_iter == tables.end()) {
        return MockError(404, ErrorResponse::kResourceTypeTable, table_name, "table not found");
    }
    if (acquire_lock || renew_lock) {
        if (request.method != "POST") {
            return MockError(400, "", "", "unsupported method");
        }
        Result<CommitLockRequest> lock_request = CommitLockRequest::FromJsonString(request.body);
        if (!lock_request.ok()) {
            return MockError(400, "", "", "bad commit lock request");
        }
        state->lock_requests.push_back(lock_request.value());
        state->lock_tables.push_back(table_name);
        state->table_events.push_back(acquire_lock ? "acquire" : "renew");
        bool contended = acquire_lock && state->contended_acquires > 0;
        if (contended) {
            --state->contended_acquires;
        }
        if (contended || (renew_lock && state->lose_on_renew)) {
            CommitLockResponse not_granted(/*acquired=*/false, /*commit_user=*/std::nullopt,
                                           /*expires_at_millis=*/0, /*lease_millis=*/0,
                                           /*snapshot=*/std::nullopt);
            return JsonResponse(200, not_granted.ToJsonString().value());
        }
        CommitLockResponse response(/*acquired=*/true, lock_request.value().GetCommitUser(),
                                    /*expires_at_millis=*/1700000000000 + state->lease_millis,
                                    state->lease_millis, /*snapshot=*/std::nullopt);
        return JsonResponse(200, response.ToJsonString().value());
    }
    if (commit_table) {
        if (request.method != "POST") {
            return MockError(400, "", "", "unsupported method");
        }
        state->last_commit_body = request.body;
        state->last_commit_table = table_name;
        state->commit_tables.push_back(table_name);
        state->table_events.push_back("commit");
        ++state->commit_requests;
        if (state->accept_commit_then_report_unavailable) {
            if (state->commit_requests == 1) {
                Result<CommitTableRequest> taken = CommitTableRequest::FromJsonString(request.body);
                if (taken.ok()) {
                    Result<std::string> json = taken.value().GetSnapshot().ToJsonString();
                    if (json.ok()) {
                        state->current_snapshot = json.value();
                    }
                }
                if (state->accepted_commit_response_code == 200) {
                    return JsonResponse(200, R"({"success": null})");
                }
                if (state->accepted_commit_response_code == 204) {
                    return JsonResponse(204, "");
                }
                MockRestServer::Response response = MockError(state->accepted_commit_response_code,
                                                              "", "", "commit outcome unknown");
                response.headers["Location"] = request.path;
                return response;
            }
            bool based_on_held = false;
            Result<CommitTableRequest> later = CommitTableRequest::FromJsonString(request.body);
            if (later.ok() && state->current_snapshot) {
                Result<Snapshot> held = Snapshot::FromJsonString(state->current_snapshot.value());
                based_on_held =
                    held.ok() && later.value().GetBaseSnapshotUuid() == held.value().Uuid();
                if (based_on_held) {
                    Result<std::string> json = later.value().GetSnapshot().ToJsonString();
                    if (json.ok()) {
                        state->current_snapshot = json.value();
                    }
                }
            }
            return JsonResponse(200, CommitTableResponse(based_on_held).ToJsonString().value());
        }
        if (state->break_commit_response) {
            return JsonResponse(200, "not json");
        }
        if (state->commit_response_without_outcome) {
            return JsonResponse(200, R"({"success": null})");
        }
        bool refuse = state->refuse_commit;
        if (state->refused_commits_left > 0) {
            --state->refused_commits_left;
            refuse = true;
        }
        CommitTableResponse response(!refuse);
        if (!refuse && state->update_snapshot_on_commit) {
            Result<CommitTableRequest> committed = CommitTableRequest::FromJsonString(request.body);
            if (committed.ok()) {
                Result<std::string> json = committed.value().GetSnapshot().ToJsonString();
                if (json.ok()) {
                    state->snapshots_by_table[table_name] = json.value();
                }
            }
        }
        return JsonResponse(200, response.ToJsonString().value());
    }
    if (load_snapshot) {
        if (request.method != "GET") {
            return MockError(400, "", "", "unsupported method");
        }
        state->last_snapshot_table = table_name;
        state->snapshot_requests.push_back(table_name);
        state->table_events.push_back("snapshot");
        if (state->snapshot_delay_millis > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(state->snapshot_delay_millis));
        }
        if (state->null_snapshot_response) {
            return JsonResponse(200, R"({"snapshot": null})");
        }
        std::optional<std::string> snapshot_json;
        auto by_table = state->snapshots_by_table.find(table_name);
        if (by_table != state->snapshots_by_table.end()) {
            snapshot_json = by_table->second;
        } else {
            snapshot_json = state->current_snapshot;
        }
        if (!snapshot_json) {
            return MockError(404, ErrorResponse::kResourceTypeSnapshot, table_name,
                             "snapshot not found");
        }
        return JsonResponse(200, fmt::format(R"({{"snapshot":{{"snapshot":{},"recordCount":1,)"
                                             R"("fileSizeInBytes":2,"fileCount":3,)"
                                             R"("lastFileCreationTime":4}}}})",
                                             snapshot_json.value()));
    }
    if (list_snapshots) {
        // two pages, out of order to exercise pagination and sorting
        auto token_iter = request.query_params.find(RestApi::kQueryParamPageToken);
        if (token_iter == request.query_params.end()) {
            return JsonResponse(
                200, fmt::format(R"({{"snapshots":[{}],"nextPageToken":"1"}})", SnapshotJson(2)));
        }
        return JsonResponse(200, fmt::format(R"({{"snapshots":[{}]}})", SnapshotJson(1)));
    }
    if (request.method == "GET") {
        state->get_table_requests++;
        if (state->get_table_delay_millis > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(state->get_table_delay_millis));
        }
        std::string body = TableResponseJson(table_name, table_iter->second);
        if (state->recreate_table_after_get) {
            table_iter->second = std::move(state->recreate_table_after_get.value());
            state->recreate_table_after_get.reset();
        }
        return JsonResponse(200, body);
    }
    if (request.method == "DELETE") {
        tables.erase(table_iter);
        return JsonResponse(200, "");
    }
    return MockError(400, "", "", "unsupported method");
}

}  // namespace

class RestCatalogTest : public ::testing::Test {
 protected:
    void SetUp() override {
        state_ = std::make_shared<MockCatalogState>();
        ASSERT_OK_AND_ASSIGN(
            server_, MockRestServer::Start([state = state_](const MockRestServer::Request& req) {
                return HandleCatalogRequest(state.get(), req);
            }));
        options_ = {
            {CatalogOptions::METASTORE, "rest"},
            {CatalogOptions::URI, server_->GetBaseUri()},
            {CatalogOptions::TOKEN_PROVIDER, "bear"},
            {CatalogOptions::TOKEN, kToken},
            {Options::FILE_SYSTEM, "local"},
            // mock_format is linked statically into the test binary, so its factory is
            // registered in the binary's own registry even when the real format plugin
            // dylibs register into a different one (macOS two-level namespace)
            {Options::FILE_FORMAT, "mock_format"},
            {"header.x-client-header", "from-client"},
            {"header.x-shared-header", "from-client"},
        };
    }

    void TearDown() override {
        if (server_) {
            server_->Stop();
        }
    }

    Result<std::unique_ptr<RestCatalog>> CreateRestCatalog(
        const RestHttpClient::Config& http_config = RestHttpClient::Config()) {
        return RestCatalog::Create(kWarehouse, options_, nullptr, http_config);
    }

    static RestHttpClient::Config FastRetryConfig() {
        RestHttpClient::Config config;
        config.retry_base_delay_ms = 1;
        return config;
    }

    Status CreateSampleTable(Catalog* catalog, const Identifier& identifier,
                             bool ignore_if_exists = false) {
        std::shared_ptr<arrow::Schema> schema =
            arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                           arrow::field("f1", arrow::utf8())});
        struct ArrowSchema c_schema;
        if (!arrow::ExportSchema(*schema, &c_schema).ok()) {
            return Status::Invalid("failed to export arrow schema");
        }
        Status status =
            catalog->CreateTable(identifier, &c_schema, /*partition_keys=*/{},
                                 /*primary_keys=*/{"f0"}, {{"bucket", "2"}}, ignore_if_exists);
        // CreateTable takes ownership of the exported schema only once it reaches
        // arrow::ImportSchema, which an identifier rejected by its checks never does
        if (c_schema.release != nullptr) {
            c_schema.release(&c_schema);
        }
        return status;
    }

    // Seeds `schema_json` as table `table_name` of "db1" behind the mock server and
    // expects loading the table to fail with an Invalid status carrying
    // `expected_message`.
    void ExpectBrokenSchemaRejected(Catalog* catalog, const std::string& table_name,
                                    const std::string& schema_json,
                                    const std::string& expected_message) {
        MockCatalogState::TableData table_data;
        table_data.schema_json = schema_json;
        table_data.path = "wh1/db1.db/" + table_name;
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            state_->databases["db1"][table_name] = table_data;
        }
        Status status = catalog->GetTable(Identifier("db1", table_name)).status();
        ASSERT_TRUE(status.IsInvalid()) << status.ToString();
        ASSERT_NOK_WITH_MSG(status, expected_message);
    }

    std::shared_ptr<MockCatalogState> state_;
    std::unique_ptr<MockRestServer> server_;
    std::map<std::string, std::string> options_;

    // Path the data token of `database`.`table` is requested at.
    static std::string TokenPath(const std::string& database, const std::string& table) {
        return fmt::format("/v1/{}/databases/{}/tables/{}/token", kPrefix, database, table);
    }

    std::vector<std::string> TokenRequests() {
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->token_requests;
    }

    void SeedMinimalTable(const std::string& database, const std::string& table,
                          bool is_external = false) {
        MockCatalogState::TableData table_data;
        table_data.schema_json = R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
                                 R"( "partitionKeys": [], "primaryKeys": [], "options": {}})";
        table_data.path = fmt::format("{}/{}.db/{}", kWarehouse, database, table);
        table_data.is_external = is_external;
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases[database][table] = table_data;
    }

    static void SeedLocalTable(const std::unique_ptr<UniqueTestDirectory>& dir,
                               const std::shared_ptr<arrow::Schema>& arrow_schema,
                               const std::vector<std::string>& primary_keys,
                               const std::map<std::string, std::string>& table_options,
                               const std::string& initial_rows) {
        ASSERT_OK(SchemaManager(dir->GetFileSystem(), dir->Str())
                      .CreateTable(arrow_schema, /*partition_keys=*/{}, primary_keys, table_options)
                      .status());
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<TestHelper> helper,
            TestHelper::Create(dir->Str(), table_options, /*is_streaming_mode=*/false));
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> batch,
            TestHelper::MakeRecordBatch(arrow::struct_(arrow_schema->fields()), initial_rows,
                                        /*partition_map=*/{}, /*bucket=*/0, /*row_kinds=*/{}));
        ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0, std::nullopt)
                      .status());
    }

    static void SeedLocalTableWithDevBranch(const std::unique_ptr<UniqueTestDirectory>& dir,
                                            const std::shared_ptr<arrow::Schema>& main_schema,
                                            const std::shared_ptr<arrow::Schema>& dev_schema,
                                            const std::map<std::string, std::string>& table_options,
                                            const std::string& main_rows,
                                            const std::string& dev_rows) {
        ASSERT_NO_FATAL_FAILURE(
            SeedLocalTable(dir, main_schema, /*primary_keys=*/{}, table_options, main_rows));
        ASSERT_OK(
            SchemaManager(dir->GetFileSystem(), dir->Str(), "dev")
                .CreateTable(dev_schema, /*partition_keys=*/{}, /*primary_keys=*/{}, table_options)
                .status());
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<WriteContext> seed_write_ctx,
            WriteContextBuilder(dir->Str(), "commit-user").WithBranch("dev").Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer,
                             FileStoreWrite::Create(std::move(seed_write_ctx)));
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> batch,
            TestHelper::MakeRecordBatch(arrow::struct_(dev_schema->fields()), dev_rows,
                                        /*partition_map=*/{}, /*bucket=*/0, /*row_kinds=*/{}));
        ASSERT_OK(writer->Write(std::move(batch)));
        ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs,
                             writer->PrepareCommit(/*wait_compaction=*/false, 0));
        ASSERT_OK(writer->Close());

        ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> seed_commit_ctx,
                             CommitContextBuilder(dir->Str(), "commit-user")
                                 .AddOption(Options::BRANCH, "dev")
                                 .Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> committer,
                             FileStoreCommit::Create(std::move(seed_commit_ctx)));
        ASSERT_OK(committer->Commit(msgs, 0));
    }

    static void WriteAndCommitViaCatalog(const std::shared_ptr<Catalog>& catalog,
                                         const std::string& path, const Identifier& id,
                                         const std::shared_ptr<arrow::Schema>& arrow_schema,
                                         const std::optional<std::string>& table_id,
                                         const std::string& json_rows, int64_t commit_id) {
        WriteContextBuilder write_builder(path, "commit-user");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_ctx,
                             write_builder.WithCatalog(catalog, id).Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer,
                             FileStoreWrite::Create(std::move(write_ctx)));
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> batch,
            TestHelper::MakeRecordBatch(arrow::struct_(arrow_schema->fields()), json_rows,
                                        /*partition_map=*/{}, /*bucket=*/0, /*row_kinds=*/{}));
        ASSERT_OK(writer->Write(std::move(batch)));
        ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs,
                             writer->PrepareCommit(/*wait_compaction=*/false, commit_id));
        ASSERT_OK(writer->Close());

        CommitContextBuilder commit_builder(path, "commit-user");
        commit_builder.WithCatalog(catalog, id);
        if (table_id) {
            commit_builder.WithTableId(table_id.value());
        }
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_ctx, commit_builder.Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> committer,
                             FileStoreCommit::Create(std::move(commit_ctx)));
        ASSERT_OK(committer->Commit(msgs, commit_id));
    }

    static void ReadAllRowsViaCatalog(const std::shared_ptr<Catalog>& catalog,
                                      const std::string& path, const Identifier& id,
                                      std::shared_ptr<arrow::StructArray>* out_rows) {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> scan_ctx,
                             ScanContextBuilder(path).WithCatalog(catalog, id).Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> scan,
                             TableScan::Create(std::move(scan_ctx)));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> plan, scan->CreatePlan());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> read_ctx,
                             ReadContextBuilder(path).WithCatalog(catalog, id).Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> read,
                             TableRead::Create(std::move(read_ctx)));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader,
                             read->CreateReader(plan->Splits()));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> chunks,
                             ReadResultCollector::CollectResult(std::move(reader)));
        ASSERT_GT(chunks->length(), 0);
        *out_rows = checked_pointer_cast<arrow::StructArray>(
            arrow::Concatenate(chunks->chunks(), arrow::default_memory_pool()).ValueOrDie());
    }
};

TEST_F(RestCatalogTest, CreateMergesServerConfig) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    const std::map<std::string, std::string>& merged = catalog->GetOptions();
    ASSERT_EQ(kPrefix, merged.at(RestApi::kOptionUrlPrefix));
    ASSERT_EQ("from-server", merged.at("server-override"));
    ASSERT_EQ(kWarehouse, catalog->GetRootPath());
    ASSERT_NE(nullptr, catalog->GetFileSystem());
}

TEST_F(RestCatalogTest, TableFileSystemWithoutDataToken) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> fs,
                         catalog->GetTableFileSystem(Identifier("db1", "t1")));
    // without the data token the catalog wide credentials are used for the data as well
    ASSERT_EQ(catalog->GetFileSystem(), fs);
}

TEST_F(RestCatalogTest, TableFileSystemKeepsAnExplicitlySuppliedFileSystem) {
    options_[CatalogOptions::DATA_TOKEN_ENABLED] = "true";
    SeedMinimalTable("db1", "t1");
    std::unique_ptr<UniqueTestDirectory> dir = UniqueTestDirectory::Create();
    ASSERT_NE(nullptr, dir);
    std::shared_ptr<FileSystem> custom_fs = dir->GetFileSystem();
    ASSERT_NE(nullptr, custom_fs);

    // A file system supplied to Create authenticates its own accesses and is used as-is, so
    // it is handed out for the table data even though the server issues data tokens:
    // rebuilding a delegate from the options would discard it and its CredentialProvider.
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog,
                         RestCatalog::Create(kWarehouse, options_, custom_fs));
    ASSERT_EQ(custom_fs, catalog->GetFileSystem());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> table_fs,
                         catalog->GetTableFileSystem(Identifier("db1", "t1")));
    ASSERT_EQ(custom_fs, table_fs);
    // Handing out the supplied file system asks the server for no data token.
    ASSERT_TRUE(TokenRequests().empty());

    // The same options without a supplied file system do build a token file system, so the
    // identity above comes from the supplied file system, not from data tokens being off.
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> token_catalog, CreateRestCatalog());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> token_fs,
                         token_catalog->GetTableFileSystem(Identifier("db1", "t1")));
    ASSERT_NE(custom_fs, token_fs);
}

TEST_F(RestCatalogTest, SuppliedFileSystemIgnoresUnusedSchemeMapForReads) {
    std::unique_ptr<UniqueTestDirectory> dir = UniqueTestDirectory::Create();
    ASSERT_NE(nullptr, dir);
    std::shared_ptr<FileSystem> custom_fs = dir->GetFileSystem();
    ASSERT_NE(nullptr, custom_fs);

    MockCatalogState::TableData table_data;
    table_data.schema_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
        R"( "partitionKeys": [], "primaryKeys": [],)"
        R"( "options": {"file.format": "mock_format", "manifest.format": "avro"}})";
    table_data.path = dir->Str();
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1"] = table_data;
    }

    const std::map<std::string, std::string> unused_conflicting_map = {{"oss", "oss"},
                                                                       {"OSS", "jindo"}};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> catalog,
                         Catalog::Create(kWarehouse, options_, custom_fs, unused_conflicting_map));
    for (const Identifier& id : {Identifier("db1", "t1"), Identifier("db1", "t1$ro")}) {
        SCOPED_TRACE(id.ToString());
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> table, catalog->GetTable(id));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> read_context,
                             ReadContextBuilder(table->GetRootPath()).Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> read,
                             table->NewRead(std::move(read_context)));
        ASSERT_NE(nullptr, read);
    }
}

TEST_F(RestCatalogTest, TableFileSystemWithDataToken) {
    options_[CatalogOptions::DATA_TOKEN_ENABLED] = "true";
    SeedMinimalTable("db1", "t1");
    SeedMinimalTable("db1", "t2");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> fs,
                         catalog->GetTableFileSystem(Identifier("db1", "t1")));
    ASSERT_NE(nullptr, fs);
    ASSERT_NE(catalog->GetFileSystem(), fs);

    // building it asks the server for no data token: the credentials of the table it is bound
    // to are loaded when it is first used
    ASSERT_TRUE(TokenRequests().empty());
    ASSERT_OK_AND_ASSIGN(bool exists, fs->Exists("/no-such-file"));
    ASSERT_FALSE(exists);
    ASSERT_EQ(std::vector<std::string>({TokenPath("db1", "t1")}), TokenRequests());

    // a system table reads the files of the table it belongs to, so it is served the
    // credentials of that table
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> system_table_fs,
                         catalog->GetTableFileSystem(Identifier("db1", "t1$snapshots")));
    ASSERT_OK(system_table_fs->Exists("/no-such-file"));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> other_table_fs,
                         catalog->GetTableFileSystem(Identifier("db1", "t2")));
    ASSERT_OK(other_table_fs->Exists("/no-such-file"));
    ASSERT_EQ(std::vector<std::string>(
                  {TokenPath("db1", "t1"), TokenPath("db1", "t1"), TokenPath("db1", "t2")}),
              TokenRequests());
}

TEST_F(RestCatalogTest, ExternalTableUsesConfiguredFileSystemWhenDataTokensEnabled) {
    options_[CatalogOptions::DATA_TOKEN_ENABLED] = "true";
    SeedMinimalTable("db1", "ext", /*is_external=*/true);
    SeedMinimalTable("db1", "ext$branch_b1", /*is_external=*/true);
    SeedMinimalTable("db1", "internal", /*is_external=*/false);
    MockCatalogState::TableData external_format;
    external_format.schema_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
        R"( "partitionKeys": [], "primaryKeys": [],)"
        R"( "options": {"type": "format-table", "file.format": "parquet"}})";
    external_format.path = "wh1/db1.db/ext_fmt";
    external_format.is_external = true;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["ext_fmt"] = external_format;
    }

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> ext_fs,
                         catalog->GetTableFileSystem(Identifier("db1", "ext")));
    ASSERT_EQ(catalog->GetFileSystem(), ext_fs);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> ext_branch_fs,
                         catalog->GetTableFileSystem(Identifier("db1", "ext$branch_b1")));
    ASSERT_EQ(catalog->GetFileSystem(), ext_branch_fs);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> ext_sys_fs,
                         catalog->GetTableFileSystem(Identifier("db1", "ext$snapshots")));
    ASSERT_EQ(catalog->GetFileSystem(), ext_sys_fs);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> global_sys_fs,
                         catalog->GetTableFileSystem(Identifier("sys", "tables")));
    ASSERT_EQ(catalog->GetFileSystem(), global_sys_fs);
    ASSERT_TRUE(catalog->GetTableFileSystem(Identifier("db1", "missing")).status().IsNotExist());

    ASSERT_OK_AND_ASSIGN(bool ext_managed,
                         catalog->ManagesTableSnapshots(Identifier("db1", "ext")));
    ASSERT_FALSE(ext_managed);
    ASSERT_OK_AND_ASSIGN(bool ext_main_managed,
                         catalog->ManagesTableSnapshots(Identifier("db1", "ext$branch_main")));
    ASSERT_FALSE(ext_main_managed);
    ASSERT_OK_AND_ASSIGN(bool ext_branch_managed,
                         catalog->ManagesTableSnapshots(Identifier("db1", "ext$branch_b1")));
    ASSERT_FALSE(ext_branch_managed);
    ASSERT_OK_AND_ASSIGN(bool internal_managed,
                         catalog->ManagesTableSnapshots(Identifier("db1", "internal")));
    ASSERT_TRUE(internal_managed);
    ASSERT_NOK_WITH_MSG(catalog->ManagesTableSnapshots(Identifier("db1", "ext$snapshots")),
                        "Cannot 'managesTableSnapshots' for system table");
    ASSERT_TRUE(catalog->ManagesTableSnapshots(Identifier("db1", "missing")).status().IsNotExist());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->force_error_code = 500;
    }
    ASSERT_TRUE(catalog->ManagesTableSnapshots(Identifier("db1", "ext")).status().IsIOError());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->force_error_code.reset();
    }

    int32_t get_table_before = 0;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        get_table_before = state_->get_table_requests;
    }
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> ext_table,
                         catalog->GetTable(Identifier("db1", "ext")));
    ASSERT_EQ(catalog->GetFileSystem(), ext_table->GetFileSystem());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> ext_sys_table,
                         catalog->GetTable(Identifier("db1", "ext$options")));
    ASSERT_EQ(catalog->GetFileSystem(), ext_sys_table->GetFileSystem());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> ext_fmt_table,
                         catalog->GetTable(Identifier("db1", "ext_fmt")));
    ASSERT_EQ(catalog->GetFileSystem(), ext_fmt_table->GetFileSystem());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(get_table_before + 3, state_->get_table_requests);
    }
    ASSERT_TRUE(TokenRequests().empty());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> internal_fs,
                         catalog->GetTableFileSystem(Identifier("db1", "internal")));
    ASSERT_NE(catalog->GetFileSystem(), internal_fs);
    ASSERT_OK(internal_fs->Exists("/no-such-file").status());
    ASSERT_EQ(std::vector<std::string>({TokenPath("db1", "internal")}), TokenRequests());
}

TEST_F(RestCatalogTest, DataTokenFileSystemResolvesSchemesThroughTheIdentifierMap) {
    options_[CatalogOptions::DATA_TOKEN_ENABLED] = "true";
    SeedMinimalTable("db1", "t1");
    // The merged options resolve the local scheme through "local", but a scheme-to-identifier
    // map routes it to a file system that does not exist. The map must reach both the
    // catalog-level file system and the delegate a data token builds.
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RestCatalog> catalog,
        RestCatalog::Create(kWarehouse, options_, /*file_system=*/nullptr, RestHttpClient::Config(),
                            {{"file", "no-such-file-system"}}));

    // the catalog-level file system routes the local scheme to the missing backend
    Status catalog_fs_status = catalog->GetFileSystem()->Exists("/no-such-file").status();
    ASSERT_NOK(catalog_fs_status);
    ASSERT_NOK_WITH_MSG(catalog_fs_status, "no-such-file-system");

    // the delegate the data token builds routes it the same way
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> table_fs,
                         catalog->GetTableFileSystem(Identifier("db1", "t1")));
    Status table_fs_status = table_fs->Exists("/no-such-file").status();
    ASSERT_NOK(table_fs_status);
    ASSERT_NOK_WITH_MSG(table_fs_status, "no-such-file-system");
}

TEST_F(RestCatalogTest, TableFileSystemIsBoundToTheTableItWasAskedFor) {
    options_[CatalogOptions::DATA_TOKEN_ENABLED] = "true";
    SeedMinimalTable("db1.a", "t1");
    SeedMinimalTable("db1", "a.t1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());

    // the database and the table are addressed separately, so identifiers that print the
    // same must not be served the credentials of one another
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> dotted_database,
                         catalog->GetTableFileSystem(Identifier("db1.a", "t1")));
    ASSERT_OK(dotted_database->Exists("/no-such-file"));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> dotted_table,
                         catalog->GetTableFileSystem(Identifier("db1", "a.t1")));
    ASSERT_OK(dotted_table->Exists("/no-such-file"));
    ASSERT_EQ(std::vector<std::string>({TokenPath("db1.a", "t1"), TokenPath("db1", "a.t1")}),
              TokenRequests());
}

TEST_F(RestCatalogTest, TableFileSystemNormalizesTheBranch) {
    options_[CatalogOptions::DATA_TOKEN_ENABLED] = "true";
    SeedMinimalTable("db1", "t1");
    SeedMinimalTable("db1", "t1$branch_b1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());

    // the main branch is the table itself, so it shares the credentials
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> main_branch_fs,
                         catalog->GetTableFileSystem(Identifier("db1", "t1$branch_main")));
    ASSERT_OK(main_branch_fs->Exists("/no-such-file"));

    // another branch is addressed as its own object on the server, so it gets its own
    // credentials
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> branch_fs,
                         catalog->GetTableFileSystem(Identifier("db1", "t1$branch_b1")));
    ASSERT_OK(branch_fs->Exists("/no-such-file"));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> branch_system_fs,
                         catalog->GetTableFileSystem(Identifier("db1", "t1$branch_b1$snapshots")));
    ASSERT_OK(branch_system_fs->Exists("/no-such-file"));
    ASSERT_EQ(std::vector<std::string>({TokenPath("db1", "t1"), TokenPath("db1", "t1$branch_b1"),
                                        TokenPath("db1", "t1$branch_b1")}),
              TokenRequests());
}

TEST_F(RestCatalogTest, TableFileSystemIsNotRetainedPerTable) {
    options_[CatalogOptions::DATA_TOKEN_ENABLED] = "true";
    SeedMinimalTable("db1", "t1");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());

    // The catalog remembers no file system of a table, so a table dropped and recreated at
    // another location is never served the credentials of the dropped one. What is cached
    // and bounded are the file systems built from the credentials, keyed by them.
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> first,
                         catalog->GetTableFileSystem(Identifier("db1", "t1")));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> second,
                         catalog->GetTableFileSystem(Identifier("db1", "t1")));
    ASSERT_NE(first, second);

    ASSERT_OK(first->Exists("/no-such-file"));
    ASSERT_OK(second->Exists("/no-such-file"));
    ASSERT_EQ(std::vector<std::string>({TokenPath("db1", "t1"), TokenPath("db1", "t1")}),
              TokenRequests());
}

TEST_F(RestCatalogTest, RecreatedTableLoadsNewCredentialsBeforeOldTokenExpires) {
    options_[CatalogOptions::DATA_TOKEN_ENABLED] = "true";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    Identifier identifier("db1", "t1");
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    ASSERT_OK(CreateSampleTable(catalog.get(), identifier));
    ASSERT_OK_AND_ASSIGN(std::string old_location, catalog->GetTableLocation(identifier));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> first,
                         catalog->GetTableFileSystem(identifier));
    std::shared_ptr<RestTokenFileSystem> first_token_fs =
        std::dynamic_pointer_cast<RestTokenFileSystem>(first);
    ASSERT_NE(nullptr, first_token_fs);
    ASSERT_OK_AND_ASSIGN(RestToken old_token, first_token_fs->ValidToken());
    ASSERT_EQ("ak-1", old_token.token.at("fs.oss.accessKeyId"));

    ASSERT_OK(catalog->DropTable(identifier, /*ignore_if_not_exists=*/false));
    ASSERT_OK_AND_ASSIGN(bool exists, catalog->TableExists(identifier));
    ASSERT_FALSE(exists);
    ASSERT_OK(CreateSampleTable(catalog.get(), identifier));
    std::string new_location = old_location + "-recreated";
    {
        // the server hands the recreated table another location and other credentials, while
        // the expiration of the credentials of the dropped table stays the same
        std::lock_guard<std::mutex> lock(state_->mutex);
        MockCatalogState::TableData& table = state_->databases.at("db1").at("t1");
        table.path = new_location;
        table.token = {{"fs.oss.accessKeyId", "ak-2"}};
    }
    ASSERT_OK_AND_ASSIGN(std::string location, catalog->GetTableLocation(identifier));
    ASSERT_EQ(new_location, location);
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> second,
                         catalog->GetTableFileSystem(identifier));
    ASSERT_NE(first, second);
    std::shared_ptr<RestTokenFileSystem> second_token_fs =
        std::dynamic_pointer_cast<RestTokenFileSystem>(second);
    ASSERT_NE(nullptr, second_token_fs);
    ASSERT_OK_AND_ASSIGN(RestToken new_token, second_token_fs->ValidToken());
    ASSERT_EQ("ak-2", new_token.token.at("fs.oss.accessKeyId"));
    ASSERT_EQ(old_token.expires_at_millis, new_token.expires_at_millis);
    ASSERT_EQ(kDataTokenExpiresAtMillis, new_token.expires_at_millis);
    ASSERT_EQ(std::vector<std::string>({TokenPath("db1", "t1"), TokenPath("db1", "t1")}),
              TokenRequests());
}

TEST_F(RestCatalogTest, CatalogFactoryMetastoreDispatch) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> catalog, Catalog::Create(kWarehouse, options_));
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> databases, catalog->ListDatabases());
    ASSERT_TRUE(databases.empty());
    options_[CatalogOptions::METASTORE] = "something-else";
    Status status = Catalog::Create(kWarehouse, options_).status();
    ASSERT_TRUE(status.IsInvalid()) << status.ToString();
    ASSERT_NOK_WITH_MSG(status, "unsupported metastore");
}

TEST_F(RestCatalogTest, GlobalSystemTableRetainsFactoryCatalog) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<Catalog> unique_catalog,
                         Catalog::Create(kWarehouse, options_));
    std::shared_ptr<Catalog> catalog(std::move(unique_catalog));
    std::weak_ptr<Catalog> weak_catalog = catalog;
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> table,
                         catalog->GetTable(Identifier("sys", "tables")));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> scan_context,
                         ScanContextBuilder(table->GetRootPath()).Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> scan, table->NewScan(std::move(scan_context)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> plan, scan->CreatePlan());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> read_context,
                         ReadContextBuilder(table->GetRootPath()).Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> read, table->NewRead(std::move(read_context)));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader, read->CreateReader(plan->Splits()));
    catalog.reset();
    table.reset();
    ASSERT_FALSE(weak_catalog.expired());
    ASSERT_OK_AND_ASSIGN(BatchReader::ReadBatch batch, reader->NextBatch());
    ASSERT_TRUE(BatchReader::IsEofBatch(batch));
    reader->Close();
    reader.reset();
    read.reset();
    ASSERT_TRUE(weak_catalog.expired());
}

TEST_F(RestCatalogTest, CreateWithWrongTokenFails) {
    options_[CatalogOptions::TOKEN] = "wrong-token";
    ASSERT_NOK_WITH_MSG(CreateRestCatalog().status(), "not authorized");
}

TEST_F(RestCatalogTest, CreateRejectsInvalidOptions) {
    // all rejected by client side validation, before any request reaches the server
    const std::map<std::string, std::string> valid_options = options_;

    options_.erase(CatalogOptions::URI);
    ASSERT_NOK_WITH_MSG(CreateRestCatalog().status(), "'uri' must be configured");

    options_ = valid_options;
    options_.erase(CatalogOptions::TOKEN_PROVIDER);
    ASSERT_NOK_WITH_MSG(CreateRestCatalog().status(), "'token.provider' must be configured");

    options_ = valid_options;
    options_[CatalogOptions::TOKEN_PROVIDER] = "unsupported";
    Status unsupported_provider = CreateRestCatalog().status();
    ASSERT_TRUE(unsupported_provider.IsNotImplemented()) << unsupported_provider.ToString();
    ASSERT_NOK_WITH_MSG(unsupported_provider, "unsupported token provider");

    options_ = valid_options;
    options_.erase(CatalogOptions::TOKEN);
    ASSERT_NOK_WITH_MSG(CreateRestCatalog().status(), "bear token provider");
}

TEST_F(RestCatalogTest, DatabaseOperations) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());

    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    ASSERT_OK(catalog->CreateDatabase("db2", {}, /*ignore_if_exists=*/false));
    Status duplicated = catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false);
    ASSERT_TRUE(duplicated.IsExist()) << duplicated.ToString();
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/true));

    // the mock server returns one database per page
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> databases, catalog->ListDatabases());
    ASSERT_EQ((std::vector<std::string>{"db1", "db2"}), databases);

    ASSERT_OK_AND_ASSIGN(bool exists, catalog->DatabaseExists("db1"));
    ASSERT_TRUE(exists);
    ASSERT_OK_AND_ASSIGN(exists, catalog->DatabaseExists("db3"));
    ASSERT_FALSE(exists);

    ASSERT_OK_AND_ASSIGN(std::string db1_location, catalog->GetDatabaseLocation("db1"));
    ASSERT_EQ("wh1/db1.db", db1_location);
    // the location is resolved on the server, so an unknown database is reported as an error
    Status no_location = catalog->GetDatabaseLocation("db3").status();
    ASSERT_TRUE(no_location.IsNotExist()) << no_location.ToString();
    // the virtual "sys" database is never asked about and has no location
    ASSERT_OK_AND_ASSIGN(std::string sys_location, catalog->GetDatabaseLocation("sys"));
    ASSERT_EQ("", sys_location);

    ASSERT_OK(catalog->DropDatabase("db2", /*ignore_if_not_exists=*/false, /*cascade=*/false));
    ASSERT_OK(catalog->DropDatabase("db2", /*ignore_if_not_exists=*/true, /*cascade=*/false));
    Status missing = catalog->DropDatabase("db2", /*ignore_if_not_exists=*/false,
                                           /*cascade=*/false);
    ASSERT_TRUE(missing.IsNotExist()) << missing.ToString();

    ASSERT_OK(CreateSampleTable(catalog.get(), Identifier("db1", "t1")));
    ASSERT_NOK_WITH_MSG(
        catalog->DropDatabase("db1", /*ignore_if_not_exists=*/false, /*cascade=*/false),
        "non-empty database");
    // cascade drop skips the emptiness check
    ASSERT_OK(catalog->DropDatabase("db1", /*ignore_if_not_exists=*/false, /*cascade=*/true));
    ASSERT_OK_AND_ASSIGN(exists, catalog->DatabaseExists("db1"));
    ASSERT_FALSE(exists);
}

TEST_F(RestCatalogTest, TableOperations) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    Identifier identifier("db1", "t1");

    Status missing_db = CreateSampleTable(catalog.get(), Identifier("db_missing", "t1"));
    ASSERT_TRUE(missing_db.IsNotExist()) << missing_db.ToString();

    ASSERT_OK(CreateSampleTable(catalog.get(), identifier));
    Status duplicated = CreateSampleTable(catalog.get(), identifier);
    ASSERT_TRUE(duplicated.IsExist()) << duplicated.ToString();
    ASSERT_OK(CreateSampleTable(catalog.get(), identifier, /*ignore_if_exists=*/true));

    ASSERT_OK_AND_ASSIGN(std::vector<std::string> tables, catalog->ListTables("db1"));
    ASSERT_EQ((std::vector<std::string>{"t1"}), tables);
    Status list_missing = catalog->ListTables("db_missing").status();
    ASSERT_TRUE(list_missing.IsNotExist()) << list_missing.ToString();

    ASSERT_OK_AND_ASSIGN(bool exists, catalog->TableExists(identifier));
    ASSERT_TRUE(exists);
    ASSERT_OK_AND_ASSIGN(exists, catalog->TableExists(Identifier("db1", "t2")));
    ASSERT_FALSE(exists);

    ASSERT_OK_AND_ASSIGN(std::string location, catalog->GetTableLocation(identifier));
    ASSERT_EQ("wh1/db1.db/t1", location);

    int32_t requests_before_get_table = 0;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        requests_before_get_table = state_->get_table_requests;
    }
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> table, catalog->GetTable(identifier));
    ASSERT_EQ("t1", table->Name());
    ASSERT_EQ("1", table->Uuid());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(requests_before_get_table + 1, state_->get_table_requests);
    }
    std::shared_ptr<DataSchema> schema = std::dynamic_pointer_cast<DataSchema>(table->GetSchema());
    ASSERT_NE(nullptr, schema);
    ASSERT_EQ((std::vector<std::string>{"f0", "f1"}), schema->FieldNames());
    ASSERT_EQ((std::vector<std::string>{"f0"}), schema->PrimaryKeys());
    ASSERT_EQ(0, schema->Id());
    // options are enriched with the table path and audit info from the server
    ASSERT_EQ("wh1/db1.db/t1", schema->Options().at("path"));
    ASSERT_EQ("owner1", schema->Options().at("owner"));

    // "table-default." options of the merged config apply only where the caller left the
    // option unset: "write-only" is taken from the config, "bucket" keeps the value passed
    // to CreateTable instead of the configured "table-default.bucket" of 8
    ASSERT_EQ("true", schema->Options().at("write-only"));
    ASSERT_EQ("2", schema->Options().at("bucket"));

    // timeMillis is backed by the server's audit "updatedAt" instead of the current
    // time, keeping the conversion deterministic
    std::shared_ptr<TableSchema> table_schema =
        std::dynamic_pointer_cast<TableSchema>(table->GetSchema());
    ASSERT_NE(nullptr, table_schema);
    ASSERT_EQ(123, table_schema->TimeMillis());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Schema> loaded_schema,
                         catalog->LoadTableSchema(identifier));
    ASSERT_EQ((std::vector<std::string>{"f0", "f1"}), loaded_schema->FieldNames());
    Status schema_missing = catalog->LoadTableSchema(Identifier("db1", "t2")).status();
    ASSERT_TRUE(schema_missing.IsNotExist()) << schema_missing.ToString();

    // a schema comment of the server response is carried into the table schema
    MockCatalogState::TableData commented;
    commented.schema_json = R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
                            R"( "partitionKeys": [], "primaryKeys": [], "options": {},)"
                            R"( "comment": "a table comment"})";
    commented.path = "wh1/db1.db/commented";
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["commented"] = commented;
    }
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> commented_table,
                         catalog->GetTable(Identifier("db1", "commented")));
    ASSERT_EQ("a table comment", commented_table->GetSchema()->Comment().value_or(""));

    ASSERT_OK(catalog->RenameTable(identifier, Identifier("db1", "t2"),
                                   /*ignore_if_not_exists=*/false));
    ASSERT_OK_AND_ASSIGN(exists, catalog->TableExists(Identifier("db1", "t2")));
    ASSERT_TRUE(exists);
    ASSERT_OK(catalog->RenameTable(identifier, Identifier("db1", "t3"),
                                   /*ignore_if_not_exists=*/true));
    Status rename_missing = catalog->RenameTable(identifier, Identifier("db1", "t3"),
                                                 /*ignore_if_not_exists=*/false);
    ASSERT_TRUE(rename_missing.IsNotExist()) << rename_missing.ToString();

    ASSERT_OK(catalog->DropTable(Identifier("db1", "t2"), /*ignore_if_not_exists=*/false));
    ASSERT_OK(catalog->DropTable(Identifier("db1", "t2"), /*ignore_if_not_exists=*/true));
    Status drop_missing = catalog->DropTable(Identifier("db1", "t2"),
                                             /*ignore_if_not_exists=*/false);
    ASSERT_TRUE(drop_missing.IsNotExist()) << drop_missing.ToString();
}

TEST_F(RestCatalogTest, TableUuidFallsBackToFullNameWithoutServerId) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, false));
    Identifier identifier("db1", "t1");
    ASSERT_OK(CreateSampleTable(catalog.get(), identifier));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1"].id.clear();
    }

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> table, catalog->GetTable(identifier));
    ASSERT_EQ("db1.t1", table->Uuid());
    ASSERT_EQ(table->CatalogUuid(), std::nullopt);

    ASSERT_OK_AND_ASSIGN(bool committed,
                         catalog->CommitSnapshot(identifier, table->CatalogUuid(), std::nullopt,
                                                 BuildTestSnapshot(1), {}));
    ASSERT_TRUE(committed);
    std::string commit_body;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        commit_body = state_->last_commit_body;
    }
    ASSERT_OK_AND_ASSIGN(CommitTableRequest sent, CommitTableRequest::FromJsonString(commit_body));
    ASSERT_EQ(sent.GetTableId(), std::nullopt);
    ASSERT_NE(commit_body.find("\"tableId\": null"), std::string::npos) << commit_body;

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1"].id = "server-side-id";
    }
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> identified, catalog->GetTable(identifier));
    ASSERT_EQ(identified->CatalogUuid(), std::optional<std::string>("server-side-id"));
    ASSERT_EQ("server-side-id", identified->Uuid());
}

TEST_F(RestCatalogTest, ClientAndServerHeadersAreSent) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> databases, catalog->ListDatabases());
    // "header." options from both the client and the merged server config are sent as
    // http headers on every request
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ("from-client", state_->last_headers.at("x-client-header"));
        ASSERT_EQ("from-config", state_->last_headers.at("x-server-header"));
        // when the client and the server config set the same "header." option, the
        // merged config wins (overrides > client options > defaults)
        ASSERT_EQ("from-config", state_->last_headers.at("x-shared-header"));
        ASSERT_EQ(std::string("Bearer ") + kToken, state_->last_headers.at("authorization"));
    }
    // a request carrying a body declares the json content type (set before the auth
    // headers are merged, so a signing auth provider covers it)
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ("application/json", state_->last_headers.at("content-type"));
    }
}

TEST_F(RestCatalogTest, MetadataLookupDoesNotRequireDataFormatPlugin) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    MockCatalogState::TableData data;
    data.schema_json = R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],
        "partitionKeys": [], "primaryKeys": [],
        "options": {"file.format": "unavailable_format_for_metadata_test"}})";
    data.path = "wh1/db1.db/metadata_only";
    data.id = "catalog-uuid";
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["metadata_only"] = data;
    }
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> table,
                         catalog->GetTable(Identifier("db1", "metadata_only")));
    ASSERT_EQ(data.path, table->GetRootPath());
    ASSERT_EQ((std::vector<std::string>{"f0"}), table->GetSchema()->FieldNames());
    ASSERT_EQ(std::optional<std::string>("catalog-uuid"), table->CatalogUuid());
}

TEST_F(RestCatalogTest, SystemTableSchema) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    ASSERT_OK(CreateSampleTable(catalog.get(), Identifier("db1", "t1")));

    // the "options" system table has a static schema and needs no file system access
    Identifier system_identifier("db1", "t1$options");
    ASSERT_OK_AND_ASSIGN(bool exists, catalog->TableExists(system_identifier));
    ASSERT_TRUE(exists);
    ASSERT_OK_AND_ASSIGN(exists, catalog->TableExists(Identifier("db1", "t9$options")));
    ASSERT_FALSE(exists);
    ASSERT_OK_AND_ASSIGN(exists, catalog->TableExists(Identifier("db1", "t1$unsupported")));
    ASSERT_FALSE(exists);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Schema> schema,
                         catalog->LoadTableSchema(system_identifier));
    ASSERT_EQ((std::vector<std::string>{"key", "value"}), schema->FieldNames());

    int32_t requests_before = 0;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        requests_before = state_->get_table_requests;
    }
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> table, catalog->GetTable(system_identifier));
    ASSERT_EQ("t1$options", table->Name());
    ASSERT_EQ((std::vector<std::string>{"key", "value"}), table->GetSchema()->FieldNames());
    ASSERT_EQ("db1.t1$options", table->FullName());
    ASSERT_EQ("db1.t1$options", table->Uuid());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(requests_before + 1, state_->get_table_requests);
    }

    Status unsupported = catalog->LoadTableSchema(Identifier("db1", "t1$unsupported")).status();
    ASSERT_TRUE(unsupported.IsNotExist()) << unsupported.ToString();
}

TEST_F(RestCatalogTest, BranchTableLoadsBranchSchemaFromServer) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    ASSERT_OK(CreateSampleTable(catalog.get(), Identifier("db1", "t1")));

    // the identifier sent to the server keeps the branch, so the server resolves it and
    // returns the branch's own schema. The path it reports is the data table root, not
    // the branch subdirectory: readers derive "<path>/branch/branch-<name>" from the
    // branch option, so a branch path here would be applied twice
    MockCatalogState::TableData branch_data;
    branch_data.schema_json = R"({"fields": [{"id": 0, "name": "b0", "type": "INT NOT NULL"}],)"
                              R"( "partitionKeys": [], "primaryKeys": [], "options": {}})";
    branch_data.schema_id = 3;
    branch_data.path = "wh1/db1.db/t1";
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1$branch_b1"] = branch_data;
    }

    Identifier branch_identifier("db1", "t1$branch_b1");
    ASSERT_OK_AND_ASSIGN(bool exists, catalog->TableExists(branch_identifier));
    ASSERT_TRUE(exists);
    // a branch the server does not know is missing instead of silently falling back to
    // the main table
    ASSERT_OK_AND_ASSIGN(exists, catalog->TableExists(Identifier("db1", "t1$branch_missing")));
    ASSERT_FALSE(exists);

    ASSERT_OK_AND_ASSIGN(std::string location, catalog->GetTableLocation(branch_identifier));
    ASSERT_EQ("wh1/db1.db/t1", location);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> table, catalog->GetTable(branch_identifier));
    ASSERT_EQ("t1$branch_b1", table->Name());
    std::shared_ptr<DataSchema> schema = std::dynamic_pointer_cast<DataSchema>(table->GetSchema());
    ASSERT_NE(nullptr, schema);
    // the branch's own schema and schema id, not the main table's
    ASSERT_EQ((std::vector<std::string>{"b0"}), schema->FieldNames());
    ASSERT_EQ(3, schema->Id());
    ASSERT_EQ("b1", schema->Options().at(Options::BRANCH));

    // the default branch is addressed as the bare table: "t1$branch_main" resolves to
    // "t1" and carries no branch option
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> main_table,
                         catalog->GetTable(Identifier("db1", "t1$branch_main")));
    std::shared_ptr<DataSchema> main_schema =
        std::dynamic_pointer_cast<DataSchema>(main_table->GetSchema());
    ASSERT_NE(nullptr, main_schema);
    ASSERT_EQ((std::vector<std::string>{"f0", "f1"}), main_schema->FieldNames());
    ASSERT_EQ(0, main_schema->Options().count(Options::BRANCH));

    // the default branch is matched ignoring case, as in the Java client, so
    // "t1$branch_MAIN" addresses the bare table too
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> main_case_table,
                         catalog->GetTable(Identifier("db1", "t1$branch_MAIN")));
    std::shared_ptr<DataSchema> main_case_schema =
        std::dynamic_pointer_cast<DataSchema>(main_case_table->GetSchema());
    ASSERT_NE(nullptr, main_case_schema);
    ASSERT_EQ((std::vector<std::string>{"f0", "f1"}), main_case_schema->FieldNames());
    ASSERT_EQ(0, main_case_schema->Options().count(Options::BRANCH));
    // the branch the alias spells resolves to the main branch, not to a branch
    // directory named after the alias
    std::string main_case_branch =
        std::dynamic_pointer_cast<FileStoreTable>(main_case_table)->CurrentBranch();
    ASSERT_EQ("main", main_case_branch);

    // a system table on a branch resolves against the branch's data table: the system
    // suffix is stripped while the branch stays in the identifier sent to the server
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Schema> options_schema,
                         catalog->LoadTableSchema(Identifier("db1", "t1$branch_b1$options")));
    ASSERT_EQ((std::vector<std::string>{"key", "value"}), options_schema->FieldNames());
    // a missing branch fails through the system table path too instead of silently
    // resolving against the main table
    Status missing_branch =
        catalog->LoadTableSchema(Identifier("db1", "t1$branch_missing$options")).status();
    ASSERT_TRUE(missing_branch.IsNotExist()) << missing_branch.ToString();

    ASSERT_NOK_WITH_MSG(catalog->DropTable(branch_identifier, /*ignore_if_not_exists=*/false),
                        "branch table");
    ASSERT_NOK_WITH_MSG(catalog->RenameTable(branch_identifier, Identifier("db1", "t2"),
                                             /*ignore_if_not_exists=*/false),
                        "branch table");
    ASSERT_NOK_WITH_MSG(CreateSampleTable(catalog.get(), Identifier("db1", "t2$branch_b1")),
                        "branch table");
}

TEST_F(RestCatalogTest, CreateRefusesAFormatTableThisClientCouldNotOpen) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));

    // The server takes schemas this library cannot open. Without the same checks the file system
    // catalog runs, creating through this client would succeed and opening the very same table
    // through it would fail.
    auto create = [&catalog](const std::string& name, const std::shared_ptr<arrow::Schema>& schema,
                             const std::vector<std::string>& partition_keys,
                             const std::map<std::string, std::string>& options) {
        struct ArrowSchema c_schema;
        EXPECT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
        Status status = catalog->CreateTable(Identifier("db1", name), &c_schema, partition_keys,
                                             /*primary_keys=*/{}, options, false);
        if (c_schema.release != nullptr) {
            c_schema.release(&c_schema);
        }
        return status;
    };
    const std::map<std::string, std::string> format_table = {{Options::TYPE, "format-table"},
                                                             {Options::FILE_FORMAT, "parquet"}};

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->create_table_requests = 0;
    }

    // Every column a partition column leaves the data files with nothing in them.
    std::shared_ptr<arrow::Schema> only_partitions =
        arrow::schema({arrow::field("dt", arrow::utf8())});
    ASSERT_NOK_WITH_MSG(create("only_partitions", only_partitions, {"dt"}, format_table),
                        "every one of its columns");

    // A partition type this library does not support.
    std::shared_ptr<arrow::Schema> timestamp_partition =
        arrow::schema({arrow::field("f0", arrow::int32()),
                       arrow::field("dt", arrow::timestamp(arrow::TimeUnit::MICRO))});
    ASSERT_NOK_WITH_MSG(create("timestamp_partition", timestamp_partition, {"dt"}, format_table),
                        "cannot be TIMESTAMP/DECIMAL/BLOB");

    // A format table format with no reader here.
    std::shared_ptr<arrow::Schema> good =
        arrow::schema({arrow::field("f0", arrow::int32()), arrow::field("dt", arrow::utf8())});
    std::map<std::string, std::string> csv_table = format_table;
    csv_table[Options::FILE_FORMAT] = "csv";
    ASSERT_NOK_WITH_MSG(create("csv_table", good, {"dt"}, csv_table),
                        "not supported by paimon-cpp yet");

    // None of them was sent: the table must not exist on the server for another client to find.
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(0, state_->create_table_requests);
    }

    // And a schema this library can open is created and opens.
    ASSERT_OK(create("fine", good, {"dt"}, format_table));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FormatTable> table,
                         catalog->GetFormatTable(Identifier("db1", "fine")));
    ASSERT_EQ(FormatTable::Format::PARQUET, table->GetFormat());
}

TEST_F(RestCatalogTest, TableResponseWithoutAPathIsRejected) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));

    MockCatalogState::TableData no_path;
    no_path.schema_json = R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
                          R"( "partitionKeys": [], "primaryKeys": [],)"
                          R"( "options": {"type": "format-table", "file.format": "parquet"}})";
    no_path.path = "";
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["no_path"] = no_path;
    }

    // Everything built from the response reads and writes below the path. A table whose paths
    // would be checked against an empty one has no boundary at all, so the response is refused
    // rather than turned into a table. What the response said is not repeated back: a body may
    // carry credentials, so a failure to read one names the request and nothing else.
    ASSERT_NOK_WITH_MSG(catalog->GetFormatTable(Identifier("db1", "no_path")),
                        "failed to deserialize the response");
    ASSERT_NOK_WITH_MSG(catalog->GetTableLocation(Identifier("db1", "no_path")),
                        "failed to deserialize the response");
}

TEST_F(RestCatalogTest, FormatTableIsLoadedInOneRequest) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));

    MockCatalogState::TableData table_data;
    table_data.schema_json = R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
                             R"( {"id": 1, "name": "dt", "type": "STRING"}],)"
                             R"( "partitionKeys": ["dt"], "primaryKeys": [],)"
                             R"( "options": {"type": "format-table", "file.format": "parquet"}})";
    table_data.schema_id = 7;
    table_data.path = "wh1/db1.db/fmt";
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["fmt"] = table_data;
        state_->get_table_requests = 0;
    }

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FormatTable> table,
                         catalog->GetFormatTable(Identifier("db1", "fmt")));
    ASSERT_EQ("wh1/db1.db/fmt", table->Location());
    ASSERT_EQ(FormatTable::Format::PARQUET, table->GetFormat());
    ASSERT_EQ((std::vector<std::string>{"dt"}), table->PartitionKeys());
    // The location and the schema come from one response, so they cannot describe two different
    // states of the table.
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(1, state_->get_table_requests);
    }

    // This catalog holds the schema itself, so everything below the location is data - a
    // directory named "schema" there is a partition value, not metadata to skip.
    ASSERT_FALSE(table->LocationCarriesPaimonMetadata());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> opened,
                         catalog->GetTable(Identifier("db1", "fmt")));
    ASSERT_NE(nullptr, std::dynamic_pointer_cast<FormatTable>(opened));

    // A managed table stays out of this path, and so does a system table.
    ASSERT_OK(CreateSampleTable(catalog.get(), Identifier("db1", "t1")));
    ASSERT_NOK_WITH_MSG(catalog->GetFormatTable(Identifier("db1", "t1")), "is not a format table");
    ASSERT_NOK_WITH_MSG(catalog->GetFormatTable(Identifier("db1", "t1$snapshots")),
                        "for system table");
    // The database is checked before the table name is parsed, so a malformed name under "sys"
    // is refused as a system table rather than surfacing a parse error.
    ASSERT_NOK_WITH_MSG(catalog->GetFormatTable(Identifier("sys", "all_table_options")),
                        "for system table");
    ASSERT_NOK_WITH_MSG(catalog->GetFormatTable(Identifier("sys", "a$b$c$d")), "for system table");
}

TEST_F(RestCatalogTest, ScanWithCatalogReadsFormatPartitionsNamedSchemaAndBranch) {
    options_[CatalogOptions::DATA_TOKEN_ENABLED] = "true";
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    const Identifier identifier("db1", "fmt");
    MockCatalogState::TableData data;
    data.schema_json = R"({"fields": [{"id": 0, "name": "id", "type": "INT"},)"
                       R"( {"id": 1, "name": "dt", "type": "STRING"}],)"
                       R"( "partitionKeys": ["dt"], "primaryKeys": [],)"
                       R"( "options": {"type": "format-table", "file.format": "orc",)"
                       R"( "format-table.partition-path-only-value": "true"}})";
    data.path = dir->Str();
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["fmt"] = data;
    }
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Catalog> catalog, CreateRestCatalog());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FormatTable> table, catalog->GetFormatTable(identifier));
    ASSERT_OK_AND_ASSIGN(auto write_context, WriteContextBuilder(table).Finish());
    ASSERT_OK_AND_ASSIGN(auto write, table->NewWrite(std::move(write_context)));
    auto type =
        arrow::struct_({arrow::field("id", arrow::int32()), arrow::field("dt", arrow::utf8())});
    for (const std::string partition : {"schema", "branch"}) {
        ASSERT_OK_AND_ASSIGN(auto batch, TestHelper::MakeRecordBatch(
                                             type, fmt::format(R"([[1, "{}"]])", partition),
                                             {{"dt", partition}}, /*bucket=*/0, /*row_kinds=*/{}));
        ASSERT_OK(write->Write(std::move(batch)));
    }
    ASSERT_OK_AND_ASSIGN(auto messages, write->PrepareCommit());
    ASSERT_OK_AND_ASSIGN(auto commit_context, CommitContextBuilder(table).Finish());
    ASSERT_OK_AND_ASSIGN(auto commit, table->NewCommit(std::move(commit_context)));
    ASSERT_OK(commit->Commit(messages));

    ASSERT_OK_AND_ASSIGN(auto scan_context,
                         ScanContextBuilder(dir->Str()).WithCatalog(catalog, identifier).Finish());
    ASSERT_OK_AND_ASSIGN(auto scan, TableScan::Create(std::move(scan_context)));
    ASSERT_OK_AND_ASSIGN(auto plan, scan->CreatePlan());
    ASSERT_FALSE(plan->Splits().empty());
    ASSERT_EQ((std::vector<std::string>{TokenPath("db1", "fmt")}), TokenRequests());
    ASSERT_OK_AND_ASSIGN(auto read_context,
                         ReadContextBuilder(dir->Str()).WithCatalog(catalog, identifier).Finish());
    ASSERT_OK_AND_ASSIGN(auto read, TableRead::Create(std::move(read_context)));
    ASSERT_OK_AND_ASSIGN(auto reader, read->CreateReader(plan->Splits()));
    ASSERT_OK_AND_ASSIGN(auto chunks, ReadResultCollector::CollectResult(std::move(reader)));
    auto rows = checked_pointer_cast<arrow::StructArray>(
        arrow::Concatenate(chunks->chunks(), arrow::default_memory_pool()).ValueOrDie());
    ASSERT_EQ(2, rows->length());
    auto dt = checked_pointer_cast<arrow::StringArray>(rows->GetFieldByName("dt"));
    std::vector<std::string> partitions = {dt->GetString(0), dt->GetString(1)};
    std::ranges::sort(partitions);
    ASSERT_EQ((std::vector<std::string>{"branch", "schema"}), partitions);

    ASSERT_OK_AND_ASSIGN(std::string schema_json, table->GetSchema()->GetJsonSchema());
    ASSERT_OK_AND_ASSIGN(auto wrong_location,
                         ScanContextBuilder(PathUtil::JoinPath(dir->Str(), "other"))
                             .WithCatalog(catalog, identifier)
                             .SetTableSchema(schema_json)
                             .Finish());
    ASSERT_NOK_WITH_MSG(TableScan::Create(std::move(wrong_location)), "but the context targets");
}

TEST_F(RestCatalogTest, FormatTableUsesBoundFileSystemForStorageAccess) {
    options_[CatalogOptions::DATA_TOKEN_ENABLED] = "true";
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    MockCatalogState::TableData table_data;
    table_data.schema_json = R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
                             R"( "partitionKeys": [], "primaryKeys": [],)"
                             R"( "options": {"type": "format-table", "file.format": "parquet"}})";
    table_data.path = dir->Str();
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["fmt"] = table_data;
    }
    for (bool supplied_file_system : {false, true}) {
        SCOPED_TRACE(supplied_file_system);
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            state_->token_requests.clear();
        }
        std::shared_ptr<FileSystem> supplied_fs =
            supplied_file_system ? dir->GetFileSystem() : nullptr;
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog,
                             RestCatalog::Create(kWarehouse, options_, supplied_fs));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> table,
                             catalog->GetTable(Identifier("db1", "fmt")));
        ASSERT_NE(nullptr, std::dynamic_pointer_cast<FormatTable>(table));
        if (supplied_file_system) {
            ASSERT_EQ(supplied_fs, table->GetFileSystem());
        } else {
            ASSERT_NE(catalog->GetFileSystem(), table->GetFileSystem());
        }
        ASSERT_TRUE(TokenRequests().empty());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> context,
                             ScanContextBuilder(dir->Str()).Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> scan, table->NewScan(std::move(context)));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> plan, scan->CreatePlan());
        ASSERT_TRUE(plan->Splits().empty());
        if (supplied_file_system) {
            ASSERT_TRUE(TokenRequests().empty());
        } else {
            ASSERT_EQ((std::vector<std::string>{TokenPath("db1", "fmt")}), TokenRequests());
        }
    }
}

TEST_F(RestCatalogTest, FormatTableWithAnUnusableSchemaIsRejectedOnLoad) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));

    // A schema from a rest catalog never passed through table creation in this library, so the
    // checks that run there have to run again on load. Without that these would be accepted here
    // and fail only when the first reader or writer was built.
    const std::string default_fields = R"([{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
                                       R"( {"id": 1, "name": "dt", "type": "STRING"}])";
    auto seed = [this](const std::string& name, const std::string& options,
                       const std::string& partition_keys, const std::string& fields) {
        MockCatalogState::TableData table_data;
        table_data.schema_json = R"({"fields": )" + fields + R"(, "partitionKeys": )" +
                                 partition_keys + R"(, "primaryKeys": [], "options": )" + options +
                                 "}";
        table_data.path = "wh1/db1.db/" + name;
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"][name] = table_data;
    };

    // A format table format with no reader here.
    seed("csv_table", R"({"type": "format-table", "file.format": "csv"})", R"(["dt"])",
         default_fields);
    ASSERT_NOK_WITH_MSG(catalog->GetFormatTable(Identifier("db1", "csv_table")),
                        "not supported by paimon-cpp yet");

    // A row count no file could ever reach.
    seed("bad_rows",
         R"({"type": "format-table", "file.format": "parquet", "target-file-row-num": "0"})",
         R"(["dt"])", default_fields);
    ASSERT_NOK_WITH_MSG(catalog->GetFormatTable(Identifier("db1", "bad_rows")),
                        "should be at least 1");

    // The failure names the table, which is all a caller holding several has to go on.
    ASSERT_NOK_WITH_MSG(catalog->GetFormatTable(Identifier("db1", "bad_rows")), "db1.bad_rows");

    // The structural rules run here too, not only the format-table ones: a partition key that is
    // not a field of the schema is a table nothing could ever read.
    seed("bad_partition_key", R"({"type": "format-table", "file.format": "parquet"})",
         R"(["nosuchfield"])", default_fields);
    ASSERT_NOK_WITH_MSG(catalog->GetFormatTable(Identifier("db1", "bad_partition_key")),
                        "should include all partition fields");

    // Two schemas this library cannot open, refused when the table is opened rather than when a
    // reader is first built. Both are in the user guide's list of limits.
    seed("timestamp_partition", R"({"type": "format-table", "file.format": "parquet"})",
         R"(["dt"])",
         R"([{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
         // Not a raw string: `TIMESTAMP(6)"` holds the sequence that would end one.
         " {\"id\": 1, \"name\": \"dt\", \"type\": \"TIMESTAMP(6)\"}]");
    ASSERT_NOK_WITH_MSG(catalog->GetFormatTable(Identifier("db1", "timestamp_partition")),
                        "cannot be TIMESTAMP/DECIMAL/BLOB");

    seed("only_partitions", R"({"type": "format-table", "file.format": "parquet"})", R"(["dt"])",
         R"([{"id": 0, "name": "dt", "type": "STRING"}])");
    ASSERT_NOK_WITH_MSG(catalog->GetFormatTable(Identifier("db1", "only_partitions")),
                        "every one of its columns");

    seed("query_auth",
         R"({"type": "format-table", "file.format": "parquet", "query-auth.enabled": "true"})",
         R"(["dt"])", default_fields);
    ASSERT_NOK_WITH_MSG(catalog->GetFormatTable(Identifier("db1", "query_auth")),
                        "query-auth.enabled is not supported on a format table");

    // An option this library does not honour keeps its own status code, so a caller can still
    // tell "not supported yet" from "bad table".
    seed("catalog_partitions",
         R"({"type": "format-table", "file.format": "parquet",)"
         R"( "metastore.partitioned-table": "true"})",
         R"(["dt"])", default_fields);
    Status not_implemented =
        catalog->GetFormatTable(Identifier("db1", "catalog_partitions")).status();
    ASSERT_TRUE(not_implemented.IsNotImplemented()) << not_implemented.ToString();
}

TEST_F(RestCatalogTest, NestedSchemaHighestFieldId) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    MockCatalogState::TableData table_data;
    table_data.schema_json = R"({
        "fields": [
            {"id": 0, "name": "f0", "type": "INT NOT NULL"},
            {"id": 1, "name": "s", "type": {"type": "ROW",
                "fields": [{"id": 3, "name": "inner", "type": "INT"}]}},
            {"id": 2, "name": "arr", "type": {"type": "ARRAY",
                "element": {"type": "ROW",
                            "fields": [{"id": 7, "name": "deep", "type": "BIGINT"}]}}},
            {"id": 4, "name": "m", "type": {"type": "MAP",
                "key": {"type": "ROW NOT NULL",
                        "fields": [{"id": 8, "name": "k", "type": "INT NOT NULL"}]},
                "value": {"type": "ROW",
                          "fields": [{"id": 9, "name": "v", "type": "INT"}]}}}
        ],
        "partitionKeys": [],
        "primaryKeys": [],
        "options": {}
    })";
    table_data.schema_id = 5;
    table_data.path = "wh1/db1.db/nested";
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["nested"] = table_data;
    }

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> table,
                         catalog->GetTable(Identifier("db1", "nested")));
    std::shared_ptr<DataSchema> schema = std::dynamic_pointer_cast<DataSchema>(table->GetSchema());
    ASSERT_NE(nullptr, schema);
    ASSERT_EQ(5, schema->Id());
    // 9 lives inside the value row of the map: ROW, ARRAY element and MAP key/value
    // must all be traversed
    ASSERT_EQ(9, schema->HighestFieldId());
    ASSERT_EQ((std::vector<std::string>{"f0", "s", "arr", "m"}), schema->FieldNames());
}

TEST_F(RestCatalogTest, ListTablesPaged) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    ASSERT_OK(CreateSampleTable(catalog.get(), Identifier("db1", "t1")));
    ASSERT_OK(CreateSampleTable(catalog.get(), Identifier("db1", "t2")));
    ASSERT_OK(CreateSampleTable(catalog.get(), Identifier("db1", "t3")));
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> tables, catalog->ListTables("db1"));
    ASSERT_EQ((std::vector<std::string>{"t1", "t2", "t3"}), tables);
}

TEST_F(RestCatalogTest, BrokenSchemaRejected) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    ExpectBrokenSchemaRejected(catalog.get(), "duplicate",
                               R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
                               R"( {"id": 0, "name": "f1", "type": "STRING"}],)"
                               R"( "partitionKeys": [], "primaryKeys": [], "options": {}})",
                               "duplicated");
    // an id inside a nested row colliding with an outer field id is a duplicate too
    ExpectBrokenSchemaRejected(catalog.get(), "duplicate_nested",
                               R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
                               R"( {"id": 1, "name": "s", "type": {"type": "ROW",)"
                               R"( "fields": [{"id": 0, "name": "inner", "type": "INT"}]}}],)"
                               R"( "partitionKeys": [], "primaryKeys": [], "options": {}})",
                               "duplicated");
    // a field without an integer id must fail the conversion instead of being
    // silently skipped when computing highestFieldId
    ExpectBrokenSchemaRejected(catalog.get(), "no_id",
                               R"({"fields": [{"name": "f0", "type": "INT NOT NULL"}],)"
                               R"( "partitionKeys": [], "primaryKeys": [], "options": {}})",
                               "integer id");
    ExpectBrokenSchemaRejected(catalog.get(), "string_id",
                               R"({"fields": [{"id": "0", "name": "f0", "type": "INT NOT NULL"}],)"
                               R"( "partitionKeys": [], "primaryKeys": [], "options": {}})",
                               "integer id");
    // a field that is not an object fails too instead of being silently skipped
    ExpectBrokenSchemaRejected(catalog.get(), "non_object",
                               R"({"fields": [1],)"
                               R"( "partitionKeys": [], "primaryKeys": [], "options": {}})",
                               "must be an object");
    // a missing or wrong-typed member is a visible failure instead of silently
    // defaulting to an empty value (e.g. loading a partitioned table as
    // unpartitioned)
    ExpectBrokenSchemaRejected(catalog.get(), "missing_partition_keys",
                               R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
                               R"( "primaryKeys": [], "options": {}})",
                               "missing 'partitionKeys'");
    ExpectBrokenSchemaRejected(catalog.get(), "missing_primary_keys",
                               R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
                               R"( "partitionKeys": [], "options": {}})",
                               "missing 'primaryKeys'");
    ExpectBrokenSchemaRejected(catalog.get(), "missing_options",
                               R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
                               R"( "partitionKeys": [], "primaryKeys": []})",
                               "missing 'options'");
    ExpectBrokenSchemaRejected(catalog.get(), "wrong_typed_partition_keys",
                               R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
                               R"( "partitionKeys": {}, "primaryKeys": [], "options": {}})",
                               "'partitionKeys' is not an array");
    ExpectBrokenSchemaRejected(catalog.get(), "wrong_typed_primary_keys",
                               R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
                               R"( "partitionKeys": [], "primaryKeys": "f0", "options": {}})",
                               "'primaryKeys' is not an array");
    ExpectBrokenSchemaRejected(catalog.get(), "wrong_typed_options",
                               R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
                               R"( "partitionKeys": [], "primaryKeys": [], "options": []})",
                               "'options' is not an object");
}

TEST_F(RestCatalogTest, PartitionKeysRoundTrip) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    std::shared_ptr<arrow::Schema> schema =
        arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                       arrow::field("f1", arrow::utf8(), /*nullable=*/false)});
    struct ArrowSchema c_schema;
    ASSERT_TRUE(arrow::ExportSchema(*schema, &c_schema).ok());
    // The server's config sets a `table-default.bucket`, which would make this a bucketed append
    // table - and one of those needs a bucket key it has not been given.
    ASSERT_OK(catalog->CreateTable(Identifier("db1", "pt"), &c_schema,
                                   /*partition_keys=*/{"f1"}, /*primary_keys=*/{},
                                   {{"bucket", "-1"}},
                                   /*ignore_if_exists=*/false));
    // the partition keys survive both the create request and the load response conversion
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> table, catalog->GetTable(Identifier("db1", "pt")));
    std::shared_ptr<DataSchema> loaded = std::dynamic_pointer_cast<DataSchema>(table->GetSchema());
    ASSERT_NE(nullptr, loaded);
    ASSERT_EQ((std::vector<std::string>{"f1"}), loaded->PartitionKeys());
}

TEST_F(RestCatalogTest, ServerErrorIsPropagatedNotMappedToAbsent) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->force_error_code = 500;
    }
    // a server failure surfaces as an error instead of "does not exist"
    Status db_status = catalog->DatabaseExists("db1").status();
    ASSERT_NOK_WITH_MSG(db_status, "server error");
    Status table_status = catalog->TableExists(Identifier("db1", "t1")).status();
    ASSERT_NOK_WITH_MSG(table_status, "server error");
}

TEST_F(RestCatalogTest, SystemTableChecks) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_NOK_WITH_MSG(catalog->CreateDatabase("sys", {}, false), "system database");
    ASSERT_NOK_WITH_MSG(catalog->DropDatabase("sys", false, false), "system database");
    ASSERT_NOK_WITH_MSG(catalog->DropTable(Identifier("sys", "t"), false), "system table");
    ASSERT_NOK_WITH_MSG(
        catalog->RenameTable(Identifier("db1", "t1$snapshots"), Identifier("db1", "t2"), false),
        "system table");
}

TEST_F(RestCatalogTest, SystemDatabase) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    // the "sys" database and its global system tables are resolved locally without
    // contacting the server, like in FileSystemCatalog
    ASSERT_OK_AND_ASSIGN(bool exists, catalog->DatabaseExists("sys"));
    ASSERT_TRUE(exists);

    ASSERT_OK_AND_ASSIGN(std::vector<std::string> sys_tables, catalog->ListTables("sys"));
    ASSERT_TRUE(std::find(sys_tables.begin(), sys_tables.end(), "tables") != sys_tables.end());

    ASSERT_OK_AND_ASSIGN(exists, catalog->TableExists(Identifier("sys", "tables")));
    ASSERT_TRUE(exists);
    ASSERT_OK_AND_ASSIGN(exists, catalog->TableExists(Identifier("sys", "unsupported")));
    ASSERT_FALSE(exists);

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Schema> schema,
                         catalog->LoadTableSchema(Identifier("sys", "tables")));
    ASSERT_FALSE(schema->FieldNames().empty());
    Status missing = catalog->LoadTableSchema(Identifier("sys", "unsupported")).status();
    ASSERT_TRUE(missing.IsNotExist()) << missing.ToString();
}

TEST_F(RestCatalogTest, ListSnapshots) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    Identifier identifier("db1", "t1");
    ASSERT_OK(CreateSampleTable(catalog.get(), identifier));

    ASSERT_OK_AND_ASSIGN(std::vector<SnapshotInfo> snapshots,
                         catalog->ListSnapshots(identifier, ""));
    ASSERT_EQ(2, snapshots.size());
    // fetched via two pages and sorted by snapshot id
    ASSERT_EQ(1, snapshots[0].snapshot_id);
    ASSERT_EQ(2, snapshots[1].snapshot_id);
    ASSERT_EQ("user1", snapshots[0].commit_user);
    ASSERT_EQ(SnapshotInfo::CommitKind::APPEND, snapshots[0].commit_kind);

    // the default branch is addressed as the bare table, so passing it explicitly
    // equals the branch-less call
    ASSERT_OK_AND_ASSIGN(std::vector<SnapshotInfo> main_snapshots,
                         catalog->ListSnapshots(identifier, "main"));
    ASSERT_EQ(2, main_snapshots.size());
    // the match ignores case, as in the Java client, so "MAIN" is the default branch too
    ASSERT_OK_AND_ASSIGN(std::vector<SnapshotInfo> main_case_snapshots,
                         catalog->ListSnapshots(identifier, "MAIN"));
    ASSERT_EQ(2, main_case_snapshots.size());
    // a blank name is the main branch everywhere in this library, so it is the bare table here
    ASSERT_OK_AND_ASSIGN(std::vector<SnapshotInfo> blank_snapshots,
                         catalog->ListSnapshots(identifier, "   "));
    ASSERT_EQ(2, blank_snapshots.size());

    Status missing = catalog->ListSnapshots(Identifier("db1", "t9"), "").status();
    ASSERT_TRUE(missing.IsNotExist()) << missing.ToString();

    // a non-main branch is sent under its branch object name, so the server resolves
    // the branch and lists its own snapshots
    MockCatalogState::TableData branch_data;
    branch_data.schema_json = R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
                              R"( "partitionKeys": [], "primaryKeys": [], "options": {}})";
    branch_data.path = "wh1/db1.db/t1";
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1$branch_b1"] = branch_data;
    }
    ASSERT_OK_AND_ASSIGN(std::vector<SnapshotInfo> branch_snapshots,
                         catalog->ListSnapshots(identifier, "b1"));
    ASSERT_EQ(2, branch_snapshots.size());
    // a branch the server does not know is missing instead of silently falling back
    // to the main table
    Status missing_branch = catalog->ListSnapshots(identifier, "b_missing").status();
    ASSERT_TRUE(missing_branch.IsNotExist()) << missing_branch.ToString();

    // a branch must be passed as the branch argument, not encoded in the identifier
    ASSERT_NOK_WITH_MSG(catalog->ListSnapshots(Identifier("db1", "t1$branch_b1"), "").status(),
                        "branch table");
}

TEST_F(RestCatalogTest, GetLatestSnapshot) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, false));
    Identifier identifier("db1", "t1");
    ASSERT_OK(CreateSampleTable(catalog.get(), identifier));
    const Catalog& public_catalog = *catalog;
    ASSERT_OK_AND_ASSIGN(std::optional<SnapshotInfo> empty,
                         public_catalog.GetLatestSnapshot(identifier));
    ASSERT_FALSE(empty);
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->current_snapshot = SnapshotJson(7);
    }
    ASSERT_OK_AND_ASSIGN(std::optional<SnapshotInfo> snapshot,
                         public_catalog.GetLatestSnapshot(identifier));
    ASSERT_TRUE(snapshot);
    ASSERT_EQ(snapshot->snapshot_id, 7);
    ASSERT_EQ(snapshot->schema_id, 0);
}

TEST_F(RestCatalogTest, GetLatestSnapshotBranchAndErrors) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, false));
    Identifier identifier("db1", "t1");
    ASSERT_OK(CreateSampleTable(catalog.get(), identifier));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->current_snapshot = SnapshotJson(7);
        state_->databases["db1"]["t1$branch_b1"] = state_->databases["db1"]["t1"];
    }
    ASSERT_OK_AND_ASSIGN(std::optional<SnapshotInfo> snapshot,
                         catalog->GetLatestSnapshot(identifier, "b1"));
    ASSERT_TRUE(snapshot);
    ASSERT_EQ(snapshot->snapshot_id, 7);
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(state_->last_snapshot_table, "t1$branch_b1");
    }
    ASSERT_TRUE(catalog->GetLatestSnapshot(Identifier("db1", "missing"), "").status().IsNotExist());
    ASSERT_TRUE(catalog->GetLatestSnapshot(identifier, "missing").status().IsNotExist());
}

TEST_F(RestCatalogTest, FileStoreCommitIsBuiltFromTheCatalog) {
    std::unique_ptr<UniqueTestDirectory> dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    MockCatalogState::TableData table_data;
    table_data.schema_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
        R"( "partitionKeys": [], "primaryKeys": [],)"
        R"( "options": {"file.format": "mock_format", "manifest.format": "avro"}})";
    table_data.path = dir->Str();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog, CreateRestCatalog());
    ASSERT_OK(rest_catalog->CreateDatabase("db1", {}, false));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1"] = table_data;
    }
    ASSERT_TRUE(rest_catalog->SupportsVersionManagement());

    int32_t requests_before = 0;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        requests_before = state_->get_table_requests;
    }
    std::shared_ptr<Catalog> shared_catalog(std::move(rest_catalog));
    CommitContextBuilder builder(dir->Str(), "commit-user");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> context,
                         builder.WithCatalog(shared_catalog, Identifier("db1", "t1")).Finish());
    ASSERT_OK(FileStoreCommit::Create(std::move(context)));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_GT(state_->get_table_requests, requests_before);
    }
}

TEST_F(RestCatalogTest, ExternalAppendTableUsesFilesystemSnapshots) {
    options_[CatalogOptions::DATA_TOKEN_ENABLED] = "true";
    std::unique_ptr<UniqueTestDirectory> ext_dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(ext_dir);

    const std::map<std::string, std::string> table_options = {{Options::FILE_FORMAT, "orc"},
                                                              {"manifest.format", "avro"},
                                                              {Options::BUCKET, "1"},
                                                              {Options::BUCKET_KEY, "f0"}};
    std::shared_ptr<arrow::Schema> arrow_schema =
        arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                       arrow::field("f1", arrow::utf8())});
    const std::string schema_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
        R"( {"id": 1, "name": "f1", "type": "STRING"}], "partitionKeys": [], "primaryKeys": [],)"
        R"( "options": {"file.format": "orc", "manifest.format": "avro", "bucket": "1",)"
        R"( "bucket-key": "f0"}})";

    ASSERT_NO_FATAL_FAILURE(
        SeedLocalTable(ext_dir, arrow_schema, /*primary_keys=*/{}, table_options, R"([[1, "a"]])"));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog, CreateRestCatalog());
    ASSERT_OK(rest_catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    MockCatalogState::TableData ext_data;
    ext_data.schema_json = schema_json;
    ext_data.path = ext_dir->Str();
    ext_data.id = "ext-uuid";
    ext_data.is_external = true;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["ext"] = ext_data;
        state_->get_table_requests = 0;
    }

    RestCatalog* raw_catalog = rest_catalog.get();
    std::shared_ptr<Catalog> catalog(std::move(rest_catalog));
    const Identifier ext_id("db1", "ext");

    ASSERT_NO_FATAL_FAILURE(WriteAndCommitViaCatalog(catalog, ext_dir->Str(), ext_id, arrow_schema,
                                                     std::nullopt, R"([[2, "b"]])", 1));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(2, state_->get_table_requests);
    }

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> ext_table, catalog->GetTable(ext_id));
    ASSERT_EQ(catalog->GetFileSystem(), ext_table->GetFileSystem());
    ASSERT_EQ(std::optional<std::string>("ext-uuid"), ext_table->CatalogUuid());
    {
        WriteContextBuilder write_builder(ext_table->GetRootPath(), "commit-user");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_ctx,
                             write_builder.WithCatalog(catalog, ext_id).Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer,
                             ext_table->NewWrite(std::move(write_ctx)));
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> batch,
            TestHelper::MakeRecordBatch(arrow::struct_(arrow_schema->fields()), R"([[3, "c"]])",
                                        /*partition_map=*/{}, /*bucket=*/0, /*row_kinds=*/{}));
        ASSERT_OK(writer->Write(std::move(batch)));
        ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs,
                             writer->PrepareCommit(/*wait_compaction=*/false, 2));
        ASSERT_OK(writer->Close());

        CommitContextBuilder commit_builder(ext_table->GetRootPath(), "commit-user");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> commit_ctx,
                             commit_builder.WithCatalog(catalog, ext_id)
                                 .WithTableId(ext_table->CatalogUuid().value())
                                 .AddOption(Options::REST_COMMIT_ACQUIRE_LOCK, "true")
                                 .Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> committer,
                             ext_table->NewCommit(std::move(commit_ctx)));
        ASSERT_OK(committer->Commit(msgs, 2));
    }

    SnapshotManager ext_fs_snapshots(ext_dir->GetFileSystem(), ext_dir->Str());
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> ext_latest, ext_fs_snapshots.LatestSnapshot());
    ASSERT_TRUE(ext_latest.has_value());
    ASSERT_EQ(3, ext_latest.value().Id());

    std::shared_ptr<arrow::StructArray> rows;
    ASSERT_NO_FATAL_FAILURE(ReadAllRowsViaCatalog(catalog, ext_dir->Str(), ext_id, &rows));
    ASSERT_EQ(3, rows->length());
    std::shared_ptr<arrow::Int32Array> f0 =
        checked_pointer_cast<arrow::Int32Array>(rows->GetFieldByName("f0"));
    std::vector<int32_t> values = {f0->Value(0), f0->Value(1), f0->Value(2)};
    std::sort(values.begin(), values.end());
    ASSERT_EQ((std::vector<int32_t>{1, 2, 3}), values);

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_TRUE(state_->snapshot_requests.empty());
        ASSERT_TRUE(state_->commit_tables.empty());
        ASSERT_TRUE(state_->lock_tables.empty());
        ASSERT_TRUE(state_->token_requests.empty());
        ASSERT_TRUE(state_->auth_requests.empty());
    }
    ASSERT_OK_AND_ASSIGN(std::optional<SnapshotInfo> rest_latest,
                         raw_catalog->GetLatestSnapshot(ext_id, ""));
    ASSERT_FALSE(rest_latest.has_value());
}

TEST_F(RestCatalogTest, ExternalPrimaryKeyTableUsesFilesystemSnapshots) {
    options_[CatalogOptions::DATA_TOKEN_ENABLED] = "true";
    std::unique_ptr<UniqueTestDirectory> ext_pk_dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(ext_pk_dir);

    const std::map<std::string, std::string> pk_options = {
        {Options::FILE_FORMAT, "orc"}, {"manifest.format", "avro"}, {Options::BUCKET, "1"}};
    std::shared_ptr<arrow::Schema> arrow_schema =
        arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                       arrow::field("f1", arrow::utf8())});
    ASSERT_NO_FATAL_FAILURE(SeedLocalTable(ext_pk_dir, arrow_schema, /*primary_keys=*/{"f0"},
                                           pk_options, R"([[1, "old"]])"));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog, CreateRestCatalog());
    ASSERT_OK(rest_catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    MockCatalogState::TableData ext_pk_data;
    ext_pk_data.schema_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
        R"( {"id": 1, "name": "f1", "type": "STRING"}], "partitionKeys": [],)"
        R"( "primaryKeys": ["f0"],)"
        R"( "options": {"file.format": "orc", "manifest.format": "avro", "bucket": "1"}})";
    ext_pk_data.path = ext_pk_dir->Str();
    ext_pk_data.id = "ext-pk-uuid";
    ext_pk_data.is_external = true;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["ext_pk"] = ext_pk_data;
    }

    std::shared_ptr<Catalog> catalog(std::move(rest_catalog));
    const Identifier ext_pk_id("db1", "ext_pk");
    ASSERT_NO_FATAL_FAILURE(WriteAndCommitViaCatalog(
        catalog, ext_pk_dir->Str(), ext_pk_id, arrow_schema, std::nullopt, R"([[1, "new"]])", 1));

    SnapshotManager ext_pk_snapshots(ext_pk_dir->GetFileSystem(), ext_pk_dir->Str());
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> ext_pk_latest, ext_pk_snapshots.LatestSnapshot());
    ASSERT_TRUE(ext_pk_latest.has_value());
    ASSERT_EQ(2, ext_pk_latest.value().Id());

    std::shared_ptr<arrow::StructArray> pk_rows;
    ASSERT_NO_FATAL_FAILURE(ReadAllRowsViaCatalog(catalog, ext_pk_dir->Str(), ext_pk_id, &pk_rows));
    ASSERT_EQ(1, pk_rows->length());
    ASSERT_EQ(1, checked_pointer_cast<arrow::Int32Array>(pk_rows->GetFieldByName("f0"))->Value(0));
    ASSERT_EQ(
        "new",
        checked_pointer_cast<arrow::StringArray>(pk_rows->GetFieldByName("f1"))->GetString(0));

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_TRUE(state_->snapshot_requests.empty());
        ASSERT_TRUE(state_->commit_tables.empty());
        ASSERT_TRUE(state_->lock_tables.empty());
        ASSERT_TRUE(state_->token_requests.empty());
        ASSERT_TRUE(state_->auth_requests.empty());
    }
}

TEST_F(RestCatalogTest, InternalTableUsesRestSnapshotsAndCommits) {
    options_[CatalogOptions::DATA_TOKEN_ENABLED] = "true";
    std::unique_ptr<UniqueTestDirectory> internal_dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(internal_dir);

    const std::map<std::string, std::string> table_options = {{Options::FILE_FORMAT, "orc"},
                                                              {"manifest.format", "avro"},
                                                              {Options::BUCKET, "1"},
                                                              {Options::BUCKET_KEY, "f0"}};
    std::shared_ptr<arrow::Schema> arrow_schema =
        arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                       arrow::field("f1", arrow::utf8())});
    const std::string schema_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
        R"( {"id": 1, "name": "f1", "type": "STRING"}], "partitionKeys": [], "primaryKeys": [],)"
        R"( "options": {"file.format": "orc", "manifest.format": "avro", "bucket": "1",)"
        R"( "bucket-key": "f0"}})";

    ASSERT_NO_FATAL_FAILURE(SeedLocalTable(internal_dir, arrow_schema, /*primary_keys=*/{},
                                           table_options, R"([[10, "x"]])"));

    SnapshotManager internal_fs_snapshots(internal_dir->GetFileSystem(), internal_dir->Str());
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> internal_initial_snapshot,
                         internal_fs_snapshots.LatestSnapshot());
    ASSERT_TRUE(internal_initial_snapshot.has_value());
    ASSERT_OK_AND_ASSIGN(std::string internal_snapshot_json,
                         internal_initial_snapshot.value().ToJsonString());
    ASSERT_OK(internal_dir->GetFileSystem()->Delete(
        PathUtil::JoinPath(internal_dir->Str(), "snapshot"), /*recursive=*/true));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog, CreateRestCatalog());
    ASSERT_OK(rest_catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    MockCatalogState::TableData internal_data;
    internal_data.schema_json = schema_json;
    internal_data.path = internal_dir->Str();
    internal_data.id = "internal-uuid";
    internal_data.is_external = false;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["internal"] = internal_data;
        state_->snapshots_by_table["internal"] = internal_snapshot_json;
        state_->update_snapshot_on_commit = true;
        state_->get_table_requests = 0;
    }

    RestCatalog* raw_catalog = rest_catalog.get();
    std::shared_ptr<Catalog> catalog(std::move(rest_catalog));
    const Identifier internal_id("db1", "internal");
    ASSERT_NO_FATAL_FAILURE(WriteAndCommitViaCatalog(catalog, internal_dir->Str(), internal_id,
                                                     arrow_schema, "internal-uuid",
                                                     R"([[20, "y"]])", 1));

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(3, state_->get_table_requests);
        ASSERT_FALSE(state_->snapshot_requests.empty());
        for (const std::string& table : state_->snapshot_requests) {
            ASSERT_EQ("internal", table);
        }
        ASSERT_EQ(std::vector<std::string>({"internal"}), state_->commit_tables);
        ASSERT_FALSE(state_->token_requests.empty());
        for (const std::string& token_path : state_->token_requests) {
            ASSERT_EQ(TokenPath("db1", "internal"), token_path);
        }
    }
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> internal_latest,
                         raw_catalog->LoadSnapshot(internal_id));
    ASSERT_TRUE(internal_latest.has_value());
    ASSERT_EQ(2, internal_latest.value().Id());
    ASSERT_OK_AND_ASSIGN(
        bool internal_snapshot_dir_exists,
        internal_dir->GetFileSystem()->Exists(PathUtil::JoinPath(internal_dir->Str(), "snapshot")));
    ASSERT_FALSE(internal_snapshot_dir_exists);
}

TEST_F(RestCatalogTest, ExternalTableRejectsStaleTableIdAfterReregistration) {
    options_[CatalogOptions::DATA_TOKEN_ENABLED] = "true";
    std::unique_ptr<UniqueTestDirectory> dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);

    const std::map<std::string, std::string> table_options = {{Options::FILE_FORMAT, "orc"},
                                                              {"manifest.format", "avro"},
                                                              {Options::BUCKET, "1"},
                                                              {Options::BUCKET_KEY, "f0"}};
    std::shared_ptr<arrow::Schema> arrow_schema =
        arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                       arrow::field("f1", arrow::utf8())});
    const std::string schema_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
        R"( {"id": 1, "name": "f1", "type": "STRING"}], "partitionKeys": [], "primaryKeys": [],)"
        R"( "options": {"file.format": "orc", "manifest.format": "avro", "bucket": "1",)"
        R"( "bucket-key": "f0"}})";

    ASSERT_NO_FATAL_FAILURE(
        SeedLocalTable(dir, arrow_schema, /*primary_keys=*/{}, table_options, R"([[1, "a"]])"));
    SnapshotManager fs_snapshots(dir->GetFileSystem(), dir->Str());
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> initial_snapshot, fs_snapshots.LatestSnapshot());
    ASSERT_TRUE(initial_snapshot.has_value());
    ASSERT_OK_AND_ASSIGN(std::string initial_snapshot_json,
                         initial_snapshot.value().ToJsonString());

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog, CreateRestCatalog());
    ASSERT_OK(rest_catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    MockCatalogState::TableData table_data;
    table_data.schema_json = schema_json;
    table_data.path = dir->Str();
    table_data.id = "internal-uuid";
    table_data.is_external = false;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1"] = table_data;
        state_->snapshots_by_table["t1"] = initial_snapshot_json;
        state_->update_snapshot_on_commit = true;
    }

    RestCatalog* raw_catalog = rest_catalog.get();
    std::shared_ptr<Catalog> catalog(std::move(rest_catalog));
    const Identifier id("db1", "t1");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> old_table, catalog->GetTable(id));
    ASSERT_EQ(std::optional<std::string>("internal-uuid"), old_table->CatalogUuid());

    WriteContextBuilder write_builder(dir->Str(), "commit-user");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_ctx,
                         write_builder.WithCatalog(catalog, id).Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer,
                         old_table->NewWrite(std::move(write_ctx)));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch,
        TestHelper::MakeRecordBatch(arrow::struct_(arrow_schema->fields()), R"([[2, "b"]])",
                                    /*partition_map=*/{}, /*bucket=*/0, /*row_kinds=*/{}));
    ASSERT_OK(writer->Write(std::move(batch)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs,
                         writer->PrepareCommit(/*wait_compaction=*/false, 1));
    ASSERT_OK(writer->Close());

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<CommitContext> internal_commit_ctx,
        CommitContextBuilder(dir->Str(), "commit-user").WithCatalog(catalog, id).Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> internal_committer,
                         old_table->NewCommit(std::move(internal_commit_ctx)));
    ASSERT_OK(internal_committer->Commit(msgs, 1));
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> rest_after_internal,
                         raw_catalog->LoadSnapshot(id));
    ASSERT_TRUE(rest_after_internal.has_value());
    ASSERT_EQ(2, rest_after_internal.value().Id());

    const size_t token_requests_before = TokenRequests().size();
    table_data.id = "external-uuid";
    table_data.is_external = true;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1"] = table_data;
        state_->commit_tables.clear();
    }

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<WriteContext> stale_write_ctx,
        WriteContextBuilder(dir->Str(), "commit-user").WithCatalog(catalog, id).Finish());
    Status stale_write_status = old_table->NewWrite(std::move(stale_write_ctx)).status();
    ASSERT_TRUE(stale_write_status.IsInvalid()) << stale_write_status.ToString();
    ASSERT_NOK_WITH_MSG(stale_write_status, "db1.t1");
    ASSERT_NOK_WITH_MSG(stale_write_status, "internal-uuid");
    ASSERT_NOK_WITH_MSG(stale_write_status, "external-uuid");
    ASSERT_EQ(token_requests_before, TokenRequests().size());

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<CommitContext> implicit_uuid_commit_ctx,
        CommitContextBuilder(dir->Str(), "commit-user").WithCatalog(catalog, id).Finish());
    Status implicit_uuid_status =
        old_table->NewCommit(std::move(implicit_uuid_commit_ctx)).status();
    ASSERT_TRUE(implicit_uuid_status.IsInvalid()) << implicit_uuid_status.ToString();
    ASSERT_NOK_WITH_MSG(implicit_uuid_status, "db1.t1");
    ASSERT_NOK_WITH_MSG(implicit_uuid_status, "internal-uuid");
    ASSERT_NOK_WITH_MSG(implicit_uuid_status, "external-uuid");
    ASSERT_EQ(token_requests_before, TokenRequests().size());

    CommitContextBuilder factory_commit_builder(dir->Str(), "commit-user");
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<CommitContext> factory_commit_ctx,
        factory_commit_builder.WithCatalog(catalog, id).WithTableId("internal-uuid").Finish());
    Status factory_status = FileStoreCommit::Create(std::move(factory_commit_ctx)).status();
    ASSERT_TRUE(factory_status.IsInvalid()) << factory_status.ToString();
    ASSERT_NOK_WITH_MSG(factory_status, "db1.t1");
    ASSERT_NOK_WITH_MSG(factory_status, "internal-uuid");
    ASSERT_NOK_WITH_MSG(factory_status, "external-uuid");

    CommitContextBuilder table_commit_builder(dir->Str(), "commit-user");
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<CommitContext> table_commit_ctx,
        table_commit_builder.WithCatalog(catalog, id).WithTableId("internal-uuid").Finish());
    Status table_status = old_table->NewCommit(std::move(table_commit_ctx)).status();
    ASSERT_TRUE(table_status.IsInvalid()) << table_status.ToString();
    ASSERT_NOK_WITH_MSG(table_status, "db1.t1");
    ASSERT_NOK_WITH_MSG(table_status, "internal-uuid");
    ASSERT_NOK_WITH_MSG(table_status, "external-uuid");

    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> after_reject, fs_snapshots.LatestSnapshot());
    ASSERT_TRUE(after_reject.has_value());
    ASSERT_EQ(1, after_reject.value().Id());

    CommitContextBuilder matching_commit_builder(dir->Str(), "commit-user");
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<CommitContext> matching_commit_ctx,
        matching_commit_builder.WithCatalog(catalog, id).WithTableId("external-uuid").Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> committer,
                         FileStoreCommit::Create(std::move(matching_commit_ctx)));
    ASSERT_OK(committer->Commit(msgs, 1));

    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> after_match, fs_snapshots.LatestSnapshot());
    ASSERT_TRUE(after_match.has_value());
    ASSERT_EQ(2, after_match.value().Id());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_TRUE(state_->commit_tables.empty());
    }
}

TEST_F(RestCatalogTest, ExternalTableRejectsReregistrationAsInternalTable) {
    options_[CatalogOptions::DATA_TOKEN_ENABLED] = "true";
    std::unique_ptr<UniqueTestDirectory> ext_dir = UniqueTestDirectory::Create();
    std::unique_ptr<UniqueTestDirectory> internal_dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(ext_dir);
    ASSERT_TRUE(internal_dir);

    const std::map<std::string, std::string> table_options = {{Options::FILE_FORMAT, "orc"},
                                                              {"manifest.format", "avro"},
                                                              {Options::BUCKET, "1"},
                                                              {Options::BUCKET_KEY, "f0"}};
    std::shared_ptr<arrow::Schema> arrow_schema =
        arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                       arrow::field("f1", arrow::utf8())});
    const std::string schema_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
        R"( {"id": 1, "name": "f1", "type": "STRING"}], "partitionKeys": [], "primaryKeys": [],)"
        R"( "options": {"file.format": "orc", "manifest.format": "avro", "bucket": "1",)"
        R"( "bucket-key": "f0"}})";

    ASSERT_NO_FATAL_FAILURE(
        SeedLocalTable(ext_dir, arrow_schema, /*primary_keys=*/{}, table_options, R"([[1, "a"]])"));
    ASSERT_NO_FATAL_FAILURE(SeedLocalTable(internal_dir, arrow_schema, /*primary_keys=*/{},
                                           table_options, R"([[10, "x"]])"));
    SnapshotManager ext_fs_snapshots(ext_dir->GetFileSystem(), ext_dir->Str());
    SnapshotManager internal_fs_snapshots(internal_dir->GetFileSystem(), internal_dir->Str());
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> internal_initial_snapshot,
                         internal_fs_snapshots.LatestSnapshot());
    ASSERT_TRUE(internal_initial_snapshot.has_value());
    ASSERT_OK_AND_ASSIGN(std::string internal_snapshot_json,
                         internal_initial_snapshot.value().ToJsonString());
    ASSERT_OK(internal_dir->GetFileSystem()->Delete(
        PathUtil::JoinPath(internal_dir->Str(), "snapshot"), /*recursive=*/true));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog, CreateRestCatalog());
    ASSERT_OK(rest_catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    MockCatalogState::TableData table_data;
    table_data.schema_json = schema_json;
    table_data.path = ext_dir->Str();
    table_data.id = "external-uuid";
    table_data.is_external = true;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1"] = table_data;
        state_->update_snapshot_on_commit = true;
    }

    RestCatalog* raw_catalog = rest_catalog.get();
    std::shared_ptr<Catalog> catalog(std::move(rest_catalog));
    const Identifier id("db1", "t1");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> old_table, catalog->GetTable(id));
    ASSERT_EQ(std::optional<std::string>("external-uuid"), old_table->CatalogUuid());

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<WriteContext> write_ctx,
        WriteContextBuilder(ext_dir->Str(), "commit-user").WithCatalog(catalog, id).Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer,
                         old_table->NewWrite(std::move(write_ctx)));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch,
        TestHelper::MakeRecordBatch(arrow::struct_(arrow_schema->fields()), R"([[2, "b"]])",
                                    /*partition_map=*/{}, /*bucket=*/0, /*row_kinds=*/{}));
    ASSERT_OK(writer->Write(std::move(batch)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs,
                         writer->PrepareCommit(/*wait_compaction=*/false, 1));
    ASSERT_FALSE(msgs.empty());
    ASSERT_OK(writer->Close());

    table_data.path = internal_dir->Str();
    table_data.id = "internal-uuid";
    table_data.is_external = false;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1"] = table_data;
        state_->snapshots_by_table["t1"] = internal_snapshot_json;
    }

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<WriteContext> stale_write_ctx,
        WriteContextBuilder(ext_dir->Str(), "commit-user").WithCatalog(catalog, id).Finish());
    Status stale_write_status = old_table->NewWrite(std::move(stale_write_ctx)).status();
    ASSERT_TRUE(stale_write_status.IsInvalid()) << stale_write_status.ToString();
    ASSERT_NOK_WITH_MSG(stale_write_status, "db1.t1");
    ASSERT_NOK_WITH_MSG(stale_write_status, "no longer registered as an external table");

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> implicit_commit_ctx,
                         CommitContextBuilder(ext_dir->Str(), "commit-user")
                             .WithCatalog(catalog, id)
                             .AddOption(Options::REST_COMMIT_ACQUIRE_LOCK, "true")
                             .Finish());
    Status implicit_commit_status = old_table->NewCommit(std::move(implicit_commit_ctx)).status();
    ASSERT_TRUE(implicit_commit_status.IsInvalid()) << implicit_commit_status.ToString();
    ASSERT_NOK_WITH_MSG(implicit_commit_status, "db1.t1");
    ASSERT_NOK_WITH_MSG(implicit_commit_status, "no longer registered as an external table");

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> explicit_uuid_commit_ctx,
                         CommitContextBuilder(ext_dir->Str(), "commit-user")
                             .WithCatalog(catalog, id)
                             .WithTableId("external-uuid")
                             .Finish());
    Status explicit_uuid_status =
        old_table->NewCommit(std::move(explicit_uuid_commit_ctx)).status();
    ASSERT_TRUE(explicit_uuid_status.IsInvalid()) << explicit_uuid_status.ToString();
    ASSERT_NOK_WITH_MSG(explicit_uuid_status, "db1.t1");
    ASSERT_NOK_WITH_MSG(explicit_uuid_status, "no longer registered as an external table");

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_TRUE(state_->snapshot_requests.empty());
        ASSERT_TRUE(state_->commit_tables.empty());
        ASSERT_TRUE(state_->lock_tables.empty());
        ASSERT_TRUE(state_->token_requests.empty());
    }
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> ext_after, ext_fs_snapshots.LatestSnapshot());
    ASSERT_TRUE(ext_after.has_value());
    ASSERT_EQ(1, ext_after.value().Id());
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> rest_after, raw_catalog->LoadSnapshot(id));
    ASSERT_TRUE(rest_after.has_value());
    ASSERT_EQ(1, rest_after.value().Id());
}

TEST_F(RestCatalogTest, ExternalTableCommitUsesFilesystemLatestSchemaId) {
    std::unique_ptr<UniqueTestDirectory> dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);

    const std::map<std::string, std::string> table_options = {{Options::FILE_FORMAT, "orc"},
                                                              {"manifest.format", "avro"},
                                                              {Options::BUCKET, "1"},
                                                              {Options::BUCKET_KEY, "f0"}};
    std::shared_ptr<arrow::Schema> arrow_schema_0 =
        arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                       arrow::field("f1", arrow::utf8())});
    std::shared_ptr<arrow::Schema> arrow_schema_1 =
        arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                       arrow::field("f1", arrow::utf8()), arrow::field("f2", arrow::int32())});
    const std::string schema_0_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
        R"( {"id": 1, "name": "f1", "type": "STRING"}], "partitionKeys": [], "primaryKeys": [],)"
        R"( "options": {"file.format": "orc", "manifest.format": "avro", "bucket": "1",)"
        R"( "bucket-key": "f0"}})";

    ASSERT_NO_FATAL_FAILURE(
        SeedLocalTable(dir, arrow_schema_0, /*primary_keys=*/{}, table_options, R"([[1, "a"]])"));
    SchemaManager schema_manager(dir->GetFileSystem(), dir->Str());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema_1,
                         TableSchema::Create(/*schema_id=*/1, arrow_schema_1, /*partition_keys=*/{},
                                             /*primary_keys=*/{}, table_options));
    ASSERT_OK_AND_ASSIGN(std::string schema_1_json, schema_1->ToJsonString());
    ASSERT_OK(dir->GetFileSystem()->WriteFile(
        PathUtil::JoinPath(schema_manager.SchemaDirectory(), "schema-1"), schema_1_json,
        /*overwrite=*/false));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog, CreateRestCatalog());
    ASSERT_OK(rest_catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    MockCatalogState::TableData ext_data;
    ext_data.schema_json = schema_0_json;
    ext_data.schema_id = 0;
    ext_data.path = dir->Str();
    ext_data.id = "ext-schema-uuid";
    ext_data.is_external = true;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["ext_evolved"] = ext_data;
    }

    std::shared_ptr<Catalog> catalog(std::move(rest_catalog));
    const Identifier ext_id("db1", "ext_evolved");
    ASSERT_NO_FATAL_FAILURE(WriteAndCommitViaCatalog(catalog, dir->Str(), ext_id, arrow_schema_0,
                                                     "ext-schema-uuid", R"([[2, "b"]])", 1));

    SnapshotManager fs_snapshots(dir->GetFileSystem(), dir->Str());
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> snapshot_2, fs_snapshots.LatestSnapshot());
    ASSERT_TRUE(snapshot_2.has_value());
    ASSERT_EQ(2, snapshot_2.value().Id());
    ASSERT_EQ(1, snapshot_2.value().SchemaId());

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> ext_table, catalog->GetTable(ext_id));
    {
        WriteContextBuilder write_builder(ext_table->GetRootPath(), "commit-user");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> write_ctx,
                             write_builder.WithCatalog(catalog, ext_id).Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> writer,
                             ext_table->NewWrite(std::move(write_ctx)));
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> batch,
            TestHelper::MakeRecordBatch(arrow::struct_(arrow_schema_0->fields()), R"([[3, "c"]])",
                                        /*partition_map=*/{}, /*bucket=*/0, /*row_kinds=*/{}));
        ASSERT_OK(writer->Write(std::move(batch)));
        ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs,
                             writer->PrepareCommit(/*wait_compaction=*/false, 2));
        ASSERT_OK(writer->Close());

        CommitContextBuilder commit_builder(ext_table->GetRootPath(), "commit-user");
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<CommitContext> commit_ctx,
            commit_builder.WithCatalog(catalog, ext_id).WithTableId("ext-schema-uuid").Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> committer,
                             ext_table->NewCommit(std::move(commit_ctx)));
        ASSERT_OK(committer->Commit(msgs, 2));
    }

    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> snapshot_3, fs_snapshots.LatestSnapshot());
    ASSERT_TRUE(snapshot_3.has_value());
    ASSERT_EQ(3, snapshot_3.value().Id());
    ASSERT_EQ(1, snapshot_3.value().SchemaId());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_TRUE(state_->commit_tables.empty());
        ASSERT_TRUE(state_->snapshot_requests.empty());
    }
}

TEST_F(RestCatalogTest, ExternalTableRejectsUnpublishedSchemaId) {
    std::unique_ptr<UniqueTestDirectory> newer_dir = UniqueTestDirectory::Create();
    std::unique_ptr<UniqueTestDirectory> internal_dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(newer_dir);
    ASSERT_TRUE(internal_dir);

    const std::map<std::string, std::string> table_options = {{Options::FILE_FORMAT, "orc"},
                                                              {"manifest.format", "avro"},
                                                              {Options::BUCKET, "1"},
                                                              {Options::BUCKET_KEY, "f0"}};
    std::shared_ptr<arrow::Schema> arrow_schema_0 =
        arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                       arrow::field("f1", arrow::utf8())});
    std::shared_ptr<arrow::Schema> arrow_schema_1 =
        arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                       arrow::field("f1", arrow::utf8()), arrow::field("f2", arrow::int32())});
    const std::string schema_2_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
        R"( {"id": 1, "name": "f1", "type": "STRING"}, {"id": 2, "name": "f2", "type": "INT"}],)"
        R"( "partitionKeys": [], "primaryKeys": [],)"
        R"( "options": {"file.format": "orc", "manifest.format": "avro", "bucket": "1",)"
        R"( "bucket-key": "f0"}})";

    ASSERT_NO_FATAL_FAILURE(SeedLocalTable(newer_dir, arrow_schema_0, /*primary_keys=*/{},
                                           table_options, R"([[1, "a"]])"));
    ASSERT_OK(
        SchemaManager(internal_dir->GetFileSystem(), internal_dir->Str())
            .CreateTable(arrow_schema_0, /*partition_keys=*/{}, /*primary_keys=*/{}, table_options)
            .status());

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog, CreateRestCatalog());
    ASSERT_OK(rest_catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    MockCatalogState::TableData ext_newer_data;
    ext_newer_data.schema_json = schema_2_json;
    ext_newer_data.schema_id = 2;
    ext_newer_data.path = newer_dir->Str();
    ext_newer_data.id = "ext-newer-uuid";
    ext_newer_data.is_external = true;

    MockCatalogState::TableData internal_data;
    internal_data.schema_json = schema_2_json;
    internal_data.schema_id = 2;
    internal_data.path = internal_dir->Str();
    internal_data.id = "internal-newer-uuid";
    internal_data.is_external = false;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["ext_newer"] = ext_newer_data;
        state_->databases["db1"]["internal_newer"] = internal_data;
    }

    std::shared_ptr<Catalog> catalog(std::move(rest_catalog));
    const Identifier ext_newer_id("db1", "ext_newer");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> factory_write_ctx,
                         WriteContextBuilder(newer_dir->Str(), "commit-user")
                             .WithCatalog(catalog, ext_newer_id)
                             .Finish());
    Status factory_write_status = FileStoreWrite::Create(std::move(factory_write_ctx)).status();
    ASSERT_TRUE(factory_write_status.IsInvalid()) << factory_write_status.ToString();
    ASSERT_NOK_WITH_MSG(factory_write_status, "schema 2");

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> ext_newer_table, catalog->GetTable(ext_newer_id));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> table_write_ctx,
                         WriteContextBuilder(newer_dir->Str(), "commit-user")
                             .WithCatalog(catalog, ext_newer_id)
                             .Finish());
    Status table_write_status = ext_newer_table->NewWrite(std::move(table_write_ctx)).status();
    ASSERT_TRUE(table_write_status.IsInvalid()) << table_write_status.ToString();
    ASSERT_NOK_WITH_MSG(table_write_status, "schema 2");

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> no_catalog_write_ctx,
                         WriteContextBuilder(newer_dir->Str(), "commit-user").Finish());
    Status no_catalog_write_status =
        ext_newer_table->NewWrite(std::move(no_catalog_write_ctx)).status();
    ASSERT_TRUE(no_catalog_write_status.IsInvalid()) << no_catalog_write_status.ToString();
    ASSERT_NOK_WITH_MSG(no_catalog_write_status, "schema 2");

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> schema_2_unique,
                         TableSchema::Create(/*schema_id=*/2, arrow_schema_1, /*partition_keys=*/{},
                                             /*primary_keys=*/{}, table_options));
    std::shared_ptr<TableSchema> schema_2(std::move(schema_2_unique));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileStoreTable> plain_schema_2_table,
                         FileStoreTable::Create(newer_dir->GetFileSystem(), newer_dir->Str(),
                                                schema_2, ext_newer_id, "", "main"));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> raw_write_ctx,
                         WriteContextBuilder(newer_dir->Str(), "commit-user").Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> raw_writer,
                         plain_schema_2_table->NewWrite(std::move(raw_write_ctx)));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> newer_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(arrow_schema_1->fields()), R"([[2, "b", 20]])",
                                    /*partition_map=*/{}, /*bucket=*/0, /*row_kinds=*/{}));
    ASSERT_OK(raw_writer->Write(std::move(newer_batch)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> newer_msgs,
                         raw_writer->PrepareCommit(/*wait_compaction=*/false, 1));
    ASSERT_OK(raw_writer->Close());

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> factory_commit_ctx,
                         CommitContextBuilder(newer_dir->Str(), "commit-user")
                             .WithCatalog(catalog, ext_newer_id)
                             .WithTableId("ext-newer-uuid")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> factory_committer,
                         FileStoreCommit::Create(std::move(factory_commit_ctx)));
    Status factory_commit_status = factory_committer->Commit(newer_msgs, 1);
    ASSERT_TRUE(factory_commit_status.IsInvalid()) << factory_commit_status.ToString();
    ASSERT_NOK_WITH_MSG(factory_commit_status, "schema 2");

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> table_commit_ctx,
                         CommitContextBuilder(newer_dir->Str(), "commit-user")
                             .WithCatalog(catalog, ext_newer_id)
                             .WithTableId("ext-newer-uuid")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> table_committer,
                         ext_newer_table->NewCommit(std::move(table_commit_ctx)));
    Status table_commit_status = table_committer->Commit(newer_msgs, 1);
    ASSERT_TRUE(table_commit_status.IsInvalid()) << table_commit_status.ToString();
    ASSERT_NOK_WITH_MSG(table_commit_status, "schema 2");

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> no_catalog_commit_ctx,
                         CommitContextBuilder(newer_dir->Str(), "commit-user").Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> no_catalog_committer,
                         ext_newer_table->NewCommit(std::move(no_catalog_commit_ctx)));
    Status no_catalog_commit_status = no_catalog_committer->Commit(newer_msgs, 1);
    ASSERT_TRUE(no_catalog_commit_status.IsInvalid()) << no_catalog_commit_status.ToString();
    ASSERT_NOK_WITH_MSG(no_catalog_commit_status, "schema 2");

    SnapshotManager newer_snapshots(newer_dir->GetFileSystem(), newer_dir->Str());
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> newer_before, newer_snapshots.LatestSnapshot());
    ASSERT_TRUE(newer_before.has_value());
    ASSERT_EQ(1, newer_before.value().Id());

    SchemaManager newer_schema_manager(newer_dir->GetFileSystem(), newer_dir->Str());
    ASSERT_OK_AND_ASSIGN(std::string schema_2_disk_json, schema_2->ToJsonString());
    ASSERT_OK(newer_dir->GetFileSystem()->WriteFile(
        PathUtil::JoinPath(newer_schema_manager.SchemaDirectory(), "schema-2"), schema_2_disk_json,
        /*overwrite=*/false));
    ASSERT_OK(factory_committer->Commit(newer_msgs, 1));

    {
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> loaded_write_ctx,
                             WriteContextBuilder(newer_dir->Str(), "commit-user").Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> loaded_writer,
                             ext_newer_table->NewWrite(std::move(loaded_write_ctx)));
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<RecordBatch> loaded_batch,
            TestHelper::MakeRecordBatch(arrow::struct_(arrow_schema_1->fields()),
                                        R"([[3, "c", 30]])", /*partition_map=*/{}, /*bucket=*/0,
                                        /*row_kinds=*/{}));
        ASSERT_OK(loaded_writer->Write(std::move(loaded_batch)));
        ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> loaded_msgs,
                             loaded_writer->PrepareCommit(/*wait_compaction=*/false, 2));
        ASSERT_OK(loaded_writer->Close());
        ASSERT_OK(no_catalog_committer->Commit(loaded_msgs, 2));
    }

    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> newer_after, newer_snapshots.LatestSnapshot());
    ASSERT_TRUE(newer_after.has_value());
    ASSERT_EQ(3, newer_after.value().Id());
    ASSERT_EQ(2, newer_after.value().SchemaId());

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> fs_scan_ctx,
                         ScanContextBuilder(newer_dir->Str()).Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> fs_scan,
                         TableScan::Create(std::move(fs_scan_ctx)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> fs_plan, fs_scan->CreatePlan());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> fs_read_ctx,
                         ReadContextBuilder(newer_dir->Str()).Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> fs_read,
                         TableRead::Create(std::move(fs_read_ctx)));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> fs_reader,
                         fs_read->CreateReader(fs_plan->Splits()));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> fs_chunks,
                         ReadResultCollector::CollectResult(std::move(fs_reader)));
    ASSERT_EQ(3, fs_chunks->length());

    ASSERT_OK(newer_dir->GetFileSystem()->Delete(newer_schema_manager.SchemaDirectory(),
                                                 /*recursive=*/true));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> empty_commit_ctx,
                         CommitContextBuilder(newer_dir->Str(), "commit-user")
                             .WithCatalog(catalog, ext_newer_id)
                             .WithTableId("ext-newer-uuid")
                             .IgnoreEmptyCommit(false)
                             .Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> empty_committer,
                         FileStoreCommit::Create(std::move(empty_commit_ctx)));
    Status missing_schema_dir_status = empty_committer->Commit(/*commit_messages=*/{}, 3);
    ASSERT_TRUE(missing_schema_dir_status.IsInvalid()) << missing_schema_dir_status.ToString();
    ASSERT_NOK_WITH_MSG(missing_schema_dir_status, "no schema exists");

    const Identifier internal_id("db1", "internal_newer");
    ASSERT_NO_FATAL_FAILURE(WriteAndCommitViaCatalog(catalog, internal_dir->Str(), internal_id,
                                                     arrow_schema_1, "internal-newer-uuid",
                                                     R"([[10, "x", 100]])", 1));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(std::vector<std::string>({"internal_newer"}), state_->commit_tables);
        for (const std::string& table : state_->snapshot_requests) {
            ASSERT_EQ("internal_newer", table);
        }
    }
}

TEST_F(RestCatalogTest, ExternalTableRejectsMismatchedPath) {
    std::unique_ptr<UniqueTestDirectory> dir_a = UniqueTestDirectory::Create();
    std::unique_ptr<UniqueTestDirectory> dir_b = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir_a);
    ASSERT_TRUE(dir_b);

    const std::map<std::string, std::string> table_options = {{Options::FILE_FORMAT, "orc"},
                                                              {"manifest.format", "avro"},
                                                              {Options::BUCKET, "1"},
                                                              {Options::BUCKET_KEY, "f0"}};
    std::shared_ptr<arrow::Schema> arrow_schema =
        arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                       arrow::field("f1", arrow::utf8())});
    const std::string schema_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
        R"( {"id": 1, "name": "f1", "type": "STRING"}], "partitionKeys": [], "primaryKeys": [],)"
        R"( "options": {"file.format": "orc", "manifest.format": "avro", "bucket": "1",)"
        R"( "bucket-key": "f0"}})";

    ASSERT_NO_FATAL_FAILURE(
        SeedLocalTable(dir_a, arrow_schema, /*primary_keys=*/{}, table_options, R"([[1, "a"]])"));
    ASSERT_NO_FATAL_FAILURE(
        SeedLocalTable(dir_b, arrow_schema, /*primary_keys=*/{}, table_options, R"([[10, "x"]])"));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog, CreateRestCatalog());
    ASSERT_OK(rest_catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    MockCatalogState::TableData table_data;
    table_data.schema_json = schema_json;
    table_data.path = dir_b->Str();
    table_data.id = "ext-uuid";
    table_data.is_external = true;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["ext_path"] = table_data;
    }

    RestCatalog* raw_catalog = rest_catalog.get();
    std::shared_ptr<Catalog> catalog(std::move(rest_catalog));
    const Identifier id("db1", "ext_path");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> stale_table, catalog->GetTable(id));

    WriteContextBuilder prepared_write_builder(dir_b->Str(), "commit-user");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> prepared_write_ctx,
                         prepared_write_builder.WithCatalog(catalog, id).Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreWrite> prepared_writer,
                         stale_table->NewWrite(std::move(prepared_write_ctx)));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> prepared_batch,
        TestHelper::MakeRecordBatch(arrow::struct_(arrow_schema->fields()), R"([[20, "y"]])",
                                    /*partition_map=*/{}, /*bucket=*/0, /*row_kinds=*/{}));
    ASSERT_OK(prepared_writer->Write(std::move(prepared_batch)));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs,
                         prepared_writer->PrepareCommit(/*wait_compaction=*/false, 1));
    ASSERT_FALSE(msgs.empty());
    ASSERT_OK(prepared_writer->Close());

    table_data.path = dir_a->Str();
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["ext_path"] = table_data;
    }

    std::vector<BasicFileStatus> bucket_b_before;
    ASSERT_OK(dir_b->GetFileSystem()->ListDir(PathUtil::JoinPath(dir_b->Str(), "bucket-0"),
                                              &bucket_b_before));

    WriteContextBuilder factory_write_builder(dir_b->Str(), "commit-user");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> factory_write_ctx,
                         factory_write_builder.WithCatalog(catalog, id).Finish());
    Status factory_write_status = FileStoreWrite::Create(std::move(factory_write_ctx)).status();
    ASSERT_TRUE(factory_write_status.IsInvalid()) << factory_write_status.ToString();
    ASSERT_NOK_WITH_MSG(factory_write_status, "db1.ext_path");
    ASSERT_NOK_WITH_MSG(factory_write_status, dir_b->Str());
    ASSERT_NOK_WITH_MSG(factory_write_status, dir_a->Str());

    WriteContextBuilder table_write_builder(dir_b->Str(), "commit-user");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> table_write_ctx,
                         table_write_builder.WithCatalog(catalog, id).Finish());
    Status table_write_status = stale_table->NewWrite(std::move(table_write_ctx)).status();
    ASSERT_TRUE(table_write_status.IsInvalid()) << table_write_status.ToString();
    ASSERT_NOK_WITH_MSG(table_write_status, "db1.ext_path");
    ASSERT_NOK_WITH_MSG(table_write_status, dir_b->Str());
    ASSERT_NOK_WITH_MSG(table_write_status, dir_a->Str());

    std::vector<BasicFileStatus> bucket_b_after;
    ASSERT_OK(dir_b->GetFileSystem()->ListDir(PathUtil::JoinPath(dir_b->Str(), "bucket-0"),
                                              &bucket_b_after));
    ASSERT_EQ(bucket_b_before.size(), bucket_b_after.size());

    CommitContextBuilder factory_commit_builder(dir_b->Str(), "commit-user");
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<CommitContext> factory_commit_ctx,
        factory_commit_builder.WithCatalog(catalog, id).WithTableId("ext-uuid").Finish());
    Status factory_status = FileStoreCommit::Create(std::move(factory_commit_ctx)).status();
    ASSERT_TRUE(factory_status.IsInvalid()) << factory_status.ToString();
    ASSERT_NOK_WITH_MSG(factory_status, "db1.ext_path");
    ASSERT_NOK_WITH_MSG(factory_status, dir_b->Str());
    ASSERT_NOK_WITH_MSG(factory_status, dir_a->Str());

    CommitContextBuilder table_commit_builder(dir_b->Str(), "commit-user");
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<CommitContext> table_commit_ctx,
        table_commit_builder.WithCatalog(catalog, id).WithTableId("ext-uuid").Finish());
    Status table_status = stale_table->NewCommit(std::move(table_commit_ctx)).status();
    ASSERT_TRUE(table_status.IsInvalid()) << table_status.ToString();
    ASSERT_NOK_WITH_MSG(table_status, "db1.ext_path");
    ASSERT_NOK_WITH_MSG(table_status, dir_b->Str());
    ASSERT_NOK_WITH_MSG(table_status, dir_a->Str());

    SnapshotManager snapshots_a(dir_a->GetFileSystem(), dir_a->Str());
    SnapshotManager snapshots_b(dir_b->GetFileSystem(), dir_b->Str());
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> latest_a, snapshots_a.LatestSnapshot());
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> latest_b, snapshots_b.LatestSnapshot());
    ASSERT_TRUE(latest_a.has_value());
    ASSERT_TRUE(latest_b.has_value());
    ASSERT_EQ(1, latest_a.value().Id());
    ASSERT_EQ(1, latest_b.value().Id());

    ASSERT_NO_FATAL_FAILURE(WriteAndCommitViaCatalog(catalog, dir_a->Str() + "/", id, arrow_schema,
                                                     "ext-uuid", R"([[2, "b"]])", 1));
    ASSERT_NO_FATAL_FAILURE(WriteAndCommitViaCatalog(catalog, "file://" + dir_a->Str(), id,
                                                     arrow_schema, "ext-uuid", R"([[3, "c"]])", 2));

    table_data.path = "file://" + dir_a->Str();
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["ext_path"] = table_data;
    }
    ASSERT_NO_FATAL_FAILURE(WriteAndCommitViaCatalog(catalog, dir_a->Str(), id, arrow_schema,
                                                     "ext-uuid", R"([[4, "d"]])", 3));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Table> loaded_a, catalog->GetTable(id));
    for (const std::string& equivalent_path :
         {dir_a->Str(), dir_a->Str() + "/", "file://" + dir_a->Str(),
          "file://localhost" + dir_a->Str()}) {
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<WriteContext> eq_write_ctx,
            WriteContextBuilder(equivalent_path, "commit-user").WithCatalog(catalog, id).Finish());
        ASSERT_OK(loaded_a->NewWrite(std::move(eq_write_ctx)));

        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<CommitContext> eq_commit_ctx,
            CommitContextBuilder(equivalent_path, "commit-user").WithCatalog(catalog, id).Finish());
        ASSERT_OK(loaded_a->NewCommit(std::move(eq_commit_ctx)));

        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> eq_table_scan_ctx,
                             ScanContextBuilder(equivalent_path).WithCatalog(catalog, id).Finish());
        ASSERT_OK(loaded_a->NewScan(std::move(eq_table_scan_ctx)));

        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> eq_factory_scan_ctx,
                             ScanContextBuilder(equivalent_path).WithCatalog(catalog, id).Finish());
        ASSERT_OK(TableScan::Create(std::move(eq_factory_scan_ctx)));
    }

    const std::string otherhost_path = "file://otherhost" + dir_a->Str();
    ASSERT_OK_AND_ASSIGN(
        bool localhost_managed,
        raw_catalog->ManagesTableSnapshots(id, "ext-uuid", "file://localhost" + dir_a->Str()));
    ASSERT_FALSE(localhost_managed);
    Status otherhost_status =
        raw_catalog->ManagesTableSnapshots(id, "ext-uuid", otherhost_path).status();
    ASSERT_TRUE(otherhost_status.IsInvalid()) << otherhost_status.ToString();
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<WriteContext> otherhost_write_ctx,
        WriteContextBuilder(otherhost_path, "commit-user").WithCatalog(catalog, id).Finish());
    ASSERT_TRUE(loaded_a->NewWrite(std::move(otherhost_write_ctx)).status().IsInvalid());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> otherhost_scan_ctx,
                         ScanContextBuilder(otherhost_path).WithCatalog(catalog, id).Finish());
    ASSERT_TRUE(TableScan::Create(std::move(otherhost_scan_ctx)).status().IsInvalid());

    ASSERT_OK_AND_ASSIGN(latest_a, snapshots_a.LatestSnapshot());
    ASSERT_OK_AND_ASSIGN(latest_b, snapshots_b.LatestSnapshot());
    ASSERT_TRUE(latest_a.has_value());
    ASSERT_TRUE(latest_b.has_value());
    ASSERT_EQ(4, latest_a.value().Id());
    ASSERT_EQ(1, latest_b.value().Id());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_TRUE(state_->commit_tables.empty());
    }
}

TEST_F(RestCatalogTest, ExternalTableFilesystemOnlyBranchUsesFilesystemSnapshots) {
    std::unique_ptr<UniqueTestDirectory> dir = UniqueTestDirectory::Create();
    std::unique_ptr<UniqueTestDirectory> other_dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    ASSERT_TRUE(other_dir);

    const std::map<std::string, std::string> table_options = {{Options::FILE_FORMAT, "orc"},
                                                              {"manifest.format", "avro"},
                                                              {Options::BUCKET, "1"},
                                                              {Options::BUCKET_KEY, "f0"}};
    std::shared_ptr<arrow::Schema> arrow_schema =
        arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                       arrow::field("f1", arrow::utf8())});
    std::shared_ptr<arrow::Schema> dev_schema =
        arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                       arrow::field("f1", arrow::utf8()), arrow::field("f2", arrow::int32())});
    const std::string schema_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
        R"( {"id": 1, "name": "f1", "type": "STRING"}], "partitionKeys": [], "primaryKeys": [],)"
        R"( "options": {"file.format": "orc", "manifest.format": "avro", "bucket": "1",)"
        R"( "bucket-key": "f0"}})";

    ASSERT_NO_FATAL_FAILURE(SeedLocalTableWithDevBranch(
        dir, arrow_schema, dev_schema, table_options, R"([[1, "main"]])", R"([[10, "d1", 100]])"));
    ASSERT_OK(
        SchemaManager(other_dir->GetFileSystem(), other_dir->Str(), "dev")
            .CreateTable(dev_schema, /*partition_keys=*/{}, /*primary_keys=*/{}, table_options)
            .status());

    MockCatalogState::TableData ext_data;
    ext_data.schema_json = schema_json;
    ext_data.path = dir->Str();
    ext_data.id = "ext-uuid";
    ext_data.is_external = true;

    MockCatalogState::TableData internal_data;
    internal_data.schema_json = schema_json;
    internal_data.path = dir->Str();
    internal_data.id = "internal-uuid";
    internal_data.is_external = false;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["ext"] = ext_data;
        state_->databases["db1"]["internal"] = internal_data;
    }

    const Identifier ext_branch_id("db1", "ext$branch_dev");
    const Identifier internal_branch_id("db1", "internal$branch_dev");
    SnapshotManager main_snapshots(dir->GetFileSystem(), dir->Str());
    SnapshotManager dev_snapshots(dir->GetFileSystem(), dir->Str(), "dev");

    int64_t expected_dev_snapshot = 1;
    int64_t commit_id = 1;
    for (bool data_token_enabled : {false, true}) {
        options_[CatalogOptions::DATA_TOKEN_ENABLED] = data_token_enabled ? "true" : "false";
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog, CreateRestCatalog());
        RestCatalog* raw_catalog = rest_catalog.get();
        std::shared_ptr<Catalog> catalog(std::move(rest_catalog));

        ASSERT_OK_AND_ASSIGN(std::shared_ptr<FileSystem> branch_fs,
                             raw_catalog->GetTableFileSystem(ext_branch_id));
        ASSERT_EQ(raw_catalog->GetFileSystem(), branch_fs);

        ASSERT_OK_AND_ASSIGN(std::string branch_location,
                             raw_catalog->GetTableLocation(ext_branch_id));
        ASSERT_EQ(dir->Str(), branch_location);

        ASSERT_TRUE(raw_catalog->GetTable(ext_branch_id).status().IsNotExist());
        ASSERT_TRUE(raw_catalog->LoadTableSchema(ext_branch_id).status().IsNotExist());

        std::string resolved_location;
        ASSERT_OK_AND_ASSIGN(
            std::shared_ptr<Schema> branch_schema,
            raw_catalog->LoadTableSchemaAndLocation(ext_branch_id, &resolved_location));
        ASSERT_EQ(dir->Str(), resolved_location);
        ASSERT_EQ((std::vector<std::string>{"f0", "f1", "f2"}), branch_schema->FieldNames());

        ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableQueryAuthResult> auth_result,
                             raw_catalog->AuthTableQuery(ext_branch_id, std::nullopt));
        ASSERT_TRUE(auth_result->Filter().empty());
        ASSERT_TRUE(auth_result->ColumnMasking().empty());

        ASSERT_NO_FATAL_FAILURE(
            WriteAndCommitViaCatalog(catalog, dir->Str(), ext_branch_id, dev_schema, "ext-uuid",
                                     fmt::format(R"([[{}, "d{}", {}]])", 10 * (commit_id + 1),
                                                 commit_id + 1, 100 * (commit_id + 1)),
                                     commit_id));
        ++expected_dev_snapshot;
        ++commit_id;

        ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> dev_latest, dev_snapshots.LatestSnapshot());
        ASSERT_TRUE(dev_latest.has_value());
        ASSERT_EQ(expected_dev_snapshot, dev_latest.value().Id());

        ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> main_latest, main_snapshots.LatestSnapshot());
        ASSERT_TRUE(main_latest.has_value());
        ASSERT_EQ(1, main_latest.value().Id());

        std::shared_ptr<arrow::StructArray> dev_rows;
        ASSERT_NO_FATAL_FAILURE(
            ReadAllRowsViaCatalog(catalog, dir->Str(), ext_branch_id, &dev_rows));
        ASSERT_EQ(expected_dev_snapshot, dev_rows->length());
        ASSERT_NE(nullptr, dev_rows->GetFieldByName("f2"));
        std::shared_ptr<arrow::Int32Array> f0 =
            checked_pointer_cast<arrow::Int32Array>(dev_rows->GetFieldByName("f0"));
        std::vector<int32_t> values;
        values.reserve(dev_rows->length());
        for (int64_t i = 0; i < dev_rows->length(); ++i) {
            values.push_back(f0->Value(i));
        }
        std::sort(values.begin(), values.end());
        std::vector<int32_t> expected_values;
        for (int64_t i = 1; i <= expected_dev_snapshot; ++i) {
            expected_values.push_back(static_cast<int32_t>(10 * i));
        }
        ASSERT_EQ(expected_values, values);

        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> query_auth_scan_ctx,
                             ScanContextBuilder(dir->Str())
                                 .WithCatalog(catalog, ext_branch_id)
                                 .AddOption(Options::QUERY_AUTH_ENABLED, "true")
                                 .Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> query_auth_scan,
                             TableScan::Create(std::move(query_auth_scan_ctx)));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> query_auth_plan, query_auth_scan->CreatePlan());
        ASSERT_FALSE(query_auth_plan->Splits().empty());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> query_auth_read_ctx,
                             ReadContextBuilder(dir->Str())
                                 .WithCatalog(catalog, ext_branch_id)
                                 .AddOption(Options::QUERY_AUTH_ENABLED, "true")
                                 .Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> query_auth_read,
                             TableRead::Create(std::move(query_auth_read_ctx)));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> query_auth_reader,
                             query_auth_read->CreateReader(query_auth_plan->Splits()));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> query_auth_chunks,
                             ReadResultCollector::CollectResult(std::move(query_auth_reader)));
        ASSERT_EQ(expected_dev_snapshot, query_auth_chunks->length());

        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<ScanContext> wrong_scan_ctx,
            ScanContextBuilder(other_dir->Str()).WithCatalog(catalog, ext_branch_id).Finish());
        Status wrong_scan_status = TableScan::Create(std::move(wrong_scan_ctx)).status();
        ASSERT_TRUE(wrong_scan_status.IsInvalid()) << wrong_scan_status.ToString();

        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> missing_branch_scan_ctx,
                             ScanContextBuilder(dir->Str())
                                 .WithCatalog(catalog, Identifier("db1", "ext$branch_missing"))
                                 .Finish());
        Status missing_branch_status =
            TableScan::Create(std::move(missing_branch_scan_ctx)).status();
        ASSERT_TRUE(missing_branch_status.IsNotExist()) << missing_branch_status.ToString();

        CommitContextBuilder stale_uuid_builder(dir->Str(), "commit-user");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> stale_uuid_ctx,
                             stale_uuid_builder.WithCatalog(catalog, ext_branch_id)
                                 .WithTableId("old-uuid")
                                 .Finish());
        Status stale_uuid_status = FileStoreCommit::Create(std::move(stale_uuid_ctx)).status();
        ASSERT_TRUE(stale_uuid_status.IsInvalid()) << stale_uuid_status.ToString();
        ASSERT_NOK_WITH_MSG(stale_uuid_status, "old-uuid");
        ASSERT_NOK_WITH_MSG(stale_uuid_status, "ext-uuid");

        WriteContextBuilder wrong_path_builder(other_dir->Str(), "commit-user");
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<WriteContext> wrong_path_ctx,
                             wrong_path_builder.WithCatalog(catalog, ext_branch_id).Finish());
        Status wrong_path_status = FileStoreWrite::Create(std::move(wrong_path_ctx)).status();
        ASSERT_TRUE(wrong_path_status.IsInvalid()) << wrong_path_status.ToString();
        ASSERT_NOK_WITH_MSG(wrong_path_status, other_dir->Str());
        ASSERT_NOK_WITH_MSG(wrong_path_status, dir->Str());

        Status internal_manages_status =
            raw_catalog->ManagesTableSnapshots(internal_branch_id).status();
        ASSERT_TRUE(internal_manages_status.IsNotExist()) << internal_manages_status.ToString();
        Status internal_location_status =
            raw_catalog->GetTableLocation(internal_branch_id).status();
        ASSERT_TRUE(internal_location_status.IsNotExist()) << internal_location_status.ToString();
        if (data_token_enabled) {
            Status internal_fs_status =
                raw_catalog->GetTableFileSystem(internal_branch_id).status();
            ASSERT_TRUE(internal_fs_status.IsNotExist()) << internal_fs_status.ToString();
        } else {
            ASSERT_OK_AND_ASSIGN(
                std::unique_ptr<ScanContext> internal_scan_ctx,
                ScanContextBuilder(dir->Str()).WithCatalog(catalog, internal_branch_id).Finish());
            Status internal_scan_status = TableScan::Create(std::move(internal_scan_ctx)).status();
            ASSERT_TRUE(internal_scan_status.IsNotExist()) << internal_scan_status.ToString();
        }
        CommitContextBuilder internal_commit_builder(dir->Str(), "commit-user");
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<CommitContext> internal_commit_ctx,
            internal_commit_builder.WithCatalog(catalog, internal_branch_id).Finish());
        Status internal_commit_status =
            FileStoreCommit::Create(std::move(internal_commit_ctx)).status();
        ASSERT_TRUE(internal_commit_status.IsNotExist()) << internal_commit_status.ToString();

        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            state_->table_error_codes["ext$branch_dev"] = 403;
        }
        ASSERT_OK(raw_catalog->GetTable(Identifier("db1", "ext")).status());
        Status forbidden_manages = raw_catalog->ManagesTableSnapshots(ext_branch_id).status();
        ASSERT_TRUE(forbidden_manages.IsIOError()) << forbidden_manages.ToString();
        ASSERT_NOK_WITH_MSG(forbidden_manages, "forbidden");
        Status forbidden_location = raw_catalog->GetTableLocation(ext_branch_id).status();
        ASSERT_TRUE(forbidden_location.IsIOError()) << forbidden_location.ToString();
        ASSERT_NOK_WITH_MSG(forbidden_location, "forbidden");
        if (data_token_enabled) {
            Status forbidden_fs = raw_catalog->GetTableFileSystem(ext_branch_id).status();
            ASSERT_TRUE(forbidden_fs.IsIOError()) << forbidden_fs.ToString();
            ASSERT_NOK_WITH_MSG(forbidden_fs, "forbidden");
        } else {
            ASSERT_OK_AND_ASSIGN(
                std::unique_ptr<ScanContext> forbidden_scan_ctx,
                ScanContextBuilder(dir->Str()).WithCatalog(catalog, ext_branch_id).Finish());
            Status forbidden_scan = TableScan::Create(std::move(forbidden_scan_ctx)).status();
            ASSERT_TRUE(forbidden_scan.IsIOError()) << forbidden_scan.ToString();
            ASSERT_NOK_WITH_MSG(forbidden_scan, "forbidden");
            ASSERT_OK_AND_ASSIGN(
                std::unique_ptr<ReadContext> forbidden_read_ctx,
                ReadContextBuilder(dir->Str()).WithCatalog(catalog, ext_branch_id).Finish());
            Status forbidden_read = TableRead::Create(std::move(forbidden_read_ctx)).status();
            ASSERT_TRUE(forbidden_read.IsIOError()) << forbidden_read.ToString();
            ASSERT_NOK_WITH_MSG(forbidden_read, "forbidden");
        }
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            state_->table_error_codes.erase("ext$branch_dev");
            state_->table_error_codes["ext"] = 403;
        }
        Status main_forbidden = raw_catalog->ManagesTableSnapshots(ext_branch_id).status();
        ASSERT_TRUE(main_forbidden.IsIOError()) << main_forbidden.ToString();
        ASSERT_NOK_WITH_MSG(main_forbidden, "forbidden");
        Status main_location_forbidden = raw_catalog->GetTableLocation(ext_branch_id).status();
        ASSERT_TRUE(main_location_forbidden.IsIOError()) << main_location_forbidden.ToString();
        ASSERT_NOK_WITH_MSG(main_location_forbidden, "forbidden");
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            state_->table_error_codes.erase("ext");
        }
    }

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_TRUE(state_->snapshot_requests.empty());
        ASSERT_TRUE(state_->commit_tables.empty());
        ASSERT_TRUE(state_->lock_tables.empty());
        ASSERT_TRUE(state_->token_requests.empty());
        ASSERT_TRUE(state_->auth_requests.empty());
    }
}

TEST_F(RestCatalogTest, ExternalTableFilesystemOnlyBranchUsesContextFileSystem) {
    class DenyReadFileSystem : public MockFileSystem {
     public:
        Result<std::unique_ptr<InputStream>> Open(const std::string& /*path*/) const override {
            return Status::IOError("catalog fs denied");
        }
        Result<FileStatus> GetFileStatus(const std::string& /*path*/) const override {
            return Status::IOError("catalog fs denied");
        }
        Status ListDir(const std::string& /*directory*/,
                       std::vector<BasicFileStatus>* /*file_status_list*/) const override {
            return Status::IOError("catalog fs denied");
        }
        Status ListFileStatus(const std::string& /*path*/,
                              std::vector<FileStatus>* /*file_status_list*/) const override {
            return Status::IOError("catalog fs denied");
        }
        Result<bool> Exists(const std::string& /*path*/) const override {
            return Status::IOError("catalog fs denied");
        }
    };

    std::unique_ptr<UniqueTestDirectory> dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);

    const std::map<std::string, std::string> table_options = {{Options::FILE_FORMAT, "orc"},
                                                              {"manifest.format", "avro"},
                                                              {Options::BUCKET, "1"},
                                                              {Options::BUCKET_KEY, "f0"}};
    std::shared_ptr<arrow::Schema> arrow_schema =
        arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                       arrow::field("f1", arrow::utf8())});
    std::shared_ptr<arrow::Schema> dev_schema =
        arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                       arrow::field("f1", arrow::utf8()), arrow::field("f2", arrow::int32())});
    const std::string schema_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
        R"( {"id": 1, "name": "f1", "type": "STRING"}], "partitionKeys": [], "primaryKeys": [],)"
        R"( "options": {"file.format": "orc", "manifest.format": "avro", "bucket": "1",)"
        R"( "bucket-key": "f0"}})";

    ASSERT_NO_FATAL_FAILURE(SeedLocalTableWithDevBranch(
        dir, arrow_schema, dev_schema, table_options, R"([[1, "main"]])", R"([[10, "d1", 100]])"));

    MockCatalogState::TableData ext_data;
    ext_data.schema_json = schema_json;
    ext_data.path = dir->Str();
    ext_data.id = "ext-uuid";
    ext_data.is_external = true;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["ext"] = ext_data;
    }

    auto deny_catalog_fs = std::make_shared<DenyReadFileSystem>();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> deny_rest_catalog,
                         RestCatalog::Create(kWarehouse, options_, deny_catalog_fs));
    std::shared_ptr<Catalog> deny_catalog(std::move(deny_rest_catalog));
    const Identifier ext_branch_id("db1", "ext$branch_dev");

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<ScanContext> no_fs_scan_ctx,
        ScanContextBuilder(dir->Str()).WithCatalog(deny_catalog, ext_branch_id).Finish());
    ASSERT_NOK_WITH_MSG(TableScan::Create(std::move(no_fs_scan_ctx)), "catalog fs denied");

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<ReadContext> no_fs_read_ctx,
        ReadContextBuilder(dir->Str()).WithCatalog(deny_catalog, ext_branch_id).Finish());
    ASSERT_NOK_WITH_MSG(TableRead::Create(std::move(no_fs_read_ctx)), "catalog fs denied");

    for (bool query_auth : {false, true}) {
        ScanContextBuilder scan_builder(dir->Str());
        scan_builder.WithCatalog(deny_catalog, ext_branch_id).WithFileSystem(dir->GetFileSystem());
        ReadContextBuilder read_builder(dir->Str());
        read_builder.WithCatalog(deny_catalog, ext_branch_id).WithFileSystem(dir->GetFileSystem());
        if (query_auth) {
            scan_builder.AddOption(Options::QUERY_AUTH_ENABLED, "true");
            read_builder.AddOption(Options::QUERY_AUTH_ENABLED, "true");
        }
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> scan_ctx, scan_builder.Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> scan,
                             TableScan::Create(std::move(scan_ctx)));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> plan, scan->CreatePlan());
        ASSERT_FALSE(plan->Splits().empty());

        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> read_ctx, read_builder.Finish());
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> read,
                             TableRead::Create(std::move(read_ctx)));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader,
                             read->CreateReader(plan->Splits()));
        ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> chunks,
                             ReadResultCollector::CollectResult(std::move(reader)));
        ASSERT_EQ(1, chunks->length());
    }

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> fallback_read_ctx,
                         ReadContextBuilder(dir->Str())
                             .WithCatalog(deny_catalog, Identifier("db1", "ext"))
                             .WithFileSystem(dir->GetFileSystem())
                             .AddOption(Options::SCAN_FALLBACK_BRANCH, "dev")
                             .Finish());
    ASSERT_OK(TableRead::Create(std::move(fallback_read_ctx)));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> sys_scan_ctx,
                         ScanContextBuilder(dir->Str() + "$branch_dev$options")
                             .WithCatalog(deny_catalog, Identifier("db1", "ext$branch_dev$options"))
                             .WithFileSystem(dir->GetFileSystem())
                             .Finish());
    ASSERT_OK(TableScan::Create(std::move(sys_scan_ctx)));

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_TRUE(state_->snapshot_requests.empty());
        ASSERT_TRUE(state_->commit_tables.empty());
        ASSERT_TRUE(state_->lock_tables.empty());
        ASSERT_TRUE(state_->token_requests.empty());
        ASSERT_TRUE(state_->auth_requests.empty());
    }
}

TEST_F(RestCatalogTest, ExternalTableRejectsDirectObjectStoreCommit) {
    std::unique_ptr<UniqueTestDirectory> dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog,
                         RestCatalog::Create(kWarehouse, options_, dir->GetFileSystem()));
    ASSERT_OK(rest_catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));

    const std::string schema_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
        R"( "partitionKeys": [], "primaryKeys": [],)"
        R"( "options": {"file.format": "mock_format", "manifest.format": "avro"}})";
    const std::string ext_path = "oss://bucket/db1.db/ext_oss";
    const std::string internal_path = "oss://bucket/db1.db/internal_oss";
    ASSERT_OK_AND_ASSIGN(bool is_object_store, FileSystem::IsObjectStore(ext_path));
    ASSERT_TRUE(is_object_store);

    MockCatalogState::TableData ext_data;
    ext_data.schema_json = schema_json;
    ext_data.path = ext_path;
    ext_data.is_external = true;

    MockCatalogState::TableData internal_data;
    internal_data.schema_json = schema_json;
    internal_data.path = internal_path;
    internal_data.is_external = false;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["ext_oss"] = ext_data;
        state_->databases["db1"]["internal_oss"] = internal_data;
    }

    RestCatalog* raw_catalog = rest_catalog.get();
    std::shared_ptr<Catalog> catalog(std::move(rest_catalog));
    const Identifier ext_oss_id("db1", "ext_oss");
    ASSERT_OK_AND_ASSIGN(bool upper_scheme_managed,
                         raw_catalog->ManagesTableSnapshots(ext_oss_id, std::nullopt,
                                                            "OSS://bucket/db1.db/ext_oss/"));
    ASSERT_FALSE(upper_scheme_managed);
    ASSERT_TRUE(
        raw_catalog->ManagesTableSnapshots(ext_oss_id, std::nullopt, "oss://other/db1.db/ext_oss")
            .status()
            .IsInvalid());
    ASSERT_TRUE(
        raw_catalog->ManagesTableSnapshots(ext_oss_id, std::nullopt, "s3://bucket/db1.db/ext_oss")
            .status()
            .IsInvalid());

    CommitContextBuilder ext_builder(ext_path, "commit-user");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitContext> ext_ctx,
                         ext_builder.WithCatalog(catalog, ext_oss_id).Finish());
    Status ext_status = FileStoreCommit::Create(std::move(ext_ctx)).status();
    ASSERT_TRUE(ext_status.IsNotImplemented()) << ext_status.ToString();
    ASSERT_NOK_WITH_MSG(ext_status,
                        "commit operation does not support object store file system for now");

    CommitContextBuilder internal_builder(internal_path, "commit-user");
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<CommitContext> internal_ctx,
        internal_builder.WithCatalog(catalog, Identifier("db1", "internal_oss")).Finish());
    ASSERT_OK(FileStoreCommit::Create(std::move(internal_ctx)).status());
}

TEST_F(RestCatalogTest, ReadThroughTheCatalogAppliesItsQueryAuth) {
    std::unique_ptr<UniqueTestDirectory> dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    const std::map<std::string, std::string> table_options = {
        {Options::FILE_FORMAT, "orc"}, {Options::BUCKET, "1"}, {Options::BUCKET_KEY, "f0"}};
    auto schema = arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                                 arrow::field("f1", arrow::utf8())});
    ASSERT_OK(SchemaManager(dir->GetFileSystem(), dir->Str())
                  .CreateTable(schema, /*partition_keys=*/{}, /*primary_keys=*/{}, table_options));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TestHelper> helper,
        TestHelper::Create(dir->Str(), table_options, /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch,
        TestHelper::MakeRecordBatch(arrow::struct_(schema->fields()), R"([[1, "a"], [2, "b"]])",
                                    /*partition_map=*/{}, /*bucket=*/0,
                                    /*row_kinds=*/{}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0, std::nullopt));

    MockCatalogState::TableData table_data;
    table_data.schema_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
        R"( {"id": 1, "name": "f1", "type": "STRING"}],)"
        R"( "partitionKeys": [], "primaryKeys": [], "options": {"query-auth.enabled": "true"}})";
    table_data.path = dir->Str();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog, CreateRestCatalog());
    ASSERT_OK(rest_catalog->CreateDatabase("db1", {}, false));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1"] = table_data;
        state_->auth_filter = {
            R"({"kind": "LEAF", "transform": {"name": "FIELD_REF", "fieldRef": {"index": 0,)"
            R"( "name": "f0", "type": "INT NOT NULL"}}, "function": "GREATER_THAN",)"
            R"( "literals": [1]})"};
        state_->auth_column_masking = {{"f1", R"({"name": "CONCAT", "inputs": ["***"]})"}};
    }
    std::shared_ptr<Catalog> catalog(std::move(rest_catalog));
    const Identifier identifier("db1", "t1");

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->get_table_requests = 0;
    }
    const QueryAuthCatalog* auth_catalog = AsQueryAuthCatalog(catalog);
    ASSERT_NE(nullptr, auth_catalog);
    std::string location;
    ASSERT_OK(auth_catalog->LoadTableSchemaAndLocation(identifier, &location));
    ASSERT_EQ(dir->Str(), location);
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(1, state_->get_table_requests);
    }

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<ScanContext> scan_context,
        ScanContextBuilder(dir->Str())
            .WithCatalog(catalog, identifier)
            .SetReadFieldNames({"f1"})
            .SetPredicate(PredicateBuilder::GreaterThan(/*field_index=*/0, "f0", FieldType::INT,
                                                        Literal(static_cast<int32_t>(0))))
            .Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> scan,
                         TableScan::Create(std::move(scan_context)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> plan, scan->CreatePlan());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(
            std::vector<std::string>({fmt::format("/v1/{}/databases/db1/tables/t1/auth", kPrefix)}),
            state_->auth_requests);
        ASSERT_EQ(1u, state_->auth_request_bodies.size());
        ASSERT_OK_AND_ASSIGN(AuthTableQueryRequest sent,
                             AuthTableQueryRequest::FromJsonString(state_->auth_request_bodies[0]));
        ASSERT_EQ(std::optional<std::vector<std::string>>(std::vector<std::string>{"f1", "f0"}),
                  sent.GetSelect());
    }

    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<ReadContext> read_context,
        ReadContextBuilder(dir->Str()).AddOption(Options::QUERY_AUTH_ENABLED, "true").Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> read,
                         TableRead::Create(std::move(read_context)));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader, read->CreateReader(plan->Splits()));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> chunks,
                         ReadResultCollector::CollectResult(std::move(reader)));
    ASSERT_EQ(1, chunks->length());
    auto rows = checked_pointer_cast<arrow::StructArray>(
        arrow::Concatenate(chunks->chunks(), arrow::default_memory_pool()).ValueOrDie());
    ASSERT_EQ(2, checked_pointer_cast<arrow::Int32Array>(rows->GetFieldByName("f0"))->Value(0));
    ASSERT_EQ("***",
              checked_pointer_cast<arrow::StringArray>(rows->GetFieldByName("f1"))->GetString(0));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> disabling_read_context,
                         ReadContextBuilder(dir->Str())
                             .WithCatalog(catalog, identifier)
                             .AddOption(Options::QUERY_AUTH_ENABLED, "false")
                             .Finish());
    ASSERT_NOK_WITH_MSG(
        TableRead::Create(std::move(disabling_read_context)),
        "Invalid: Option 'query-auth.enabled' is not allowed to be disabled dynamically");

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> files_scan_context,
                         ScanContextBuilder(dir->Str() + "$files")
                             .WithCatalog(catalog, Identifier("db1", "t1$files"))
                             .Finish());
    ASSERT_NOK_WITH_MSG(TableScan::Create(std::move(files_scan_context)),
                        "NotImplemented: System table 'files' is not supported on a table with "
                        "'query-auth.enabled=true'");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> options_scan_context,
                         ScanContextBuilder(dir->Str() + "$options")
                             .WithCatalog(catalog, Identifier("db1", "t1$options"))
                             .Finish());
    ASSERT_OK(TableScan::Create(std::move(options_scan_context)));

    // A global system table identifier must not skip the catalog policy of a data table,
    // including a table whose published schema does not enable query auth.
    const Identifier system_identifier("sys", "tables");
    for (const std::string& suffix : {std::string(), std::string("$files")}) {
        SCOPED_TRACE(suffix);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> mismatched_scan_context,
                             ScanContextBuilder(dir->Str() + suffix)
                                 .WithCatalog(catalog, system_identifier)
                                 .Finish());
        Status scan_status = TableScan::Create(std::move(mismatched_scan_context)).status();
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> mismatched_read_context,
                             ReadContextBuilder(dir->Str() + suffix)
                                 .WithCatalog(catalog, system_identifier)
                                 .Finish());
        Status read_status = TableRead::Create(std::move(mismatched_read_context)).status();
        ASSERT_NOK_WITH_MSG(scan_status, "names a global system table, but the scan targets");
        ASSERT_NOK_WITH_MSG(read_status, "names a global system table, but the read targets");
    }

    const std::string global_path = PathUtil::JoinPath(dir->Str(), "sys/catalog_options");
    const Identifier global_identifier("sys", "catalog_options");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> global_scan_context,
                         ScanContextBuilder(global_path)
                             .WithCatalog(catalog, global_identifier)
                             .AddOption(CatalogOptionsSystemTable::kEnabledOption, "true")
                             .Finish());
    ASSERT_OK(TableScan::Create(std::move(global_scan_context)));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> global_read_context,
                         ReadContextBuilder(global_path)
                             .WithCatalog(catalog, global_identifier)
                             .AddOption(CatalogOptionsSystemTable::kEnabledOption, "true")
                             .Finish());
    ASSERT_OK(TableRead::Create(std::move(global_read_context)));
}

TEST_F(RestCatalogTest, GlobalPartitionsProtectsQueryAuthPartitionValues) {
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    std::map<std::string, std::string> table_options = {
        {Options::FILE_FORMAT, "orc"}, {Options::BUCKET, "1"}, {Options::BUCKET_KEY, "v"}};
    auto schema =
        arrow::schema({arrow::field("tenant", arrow::utf8()), arrow::field("v", arrow::int32())});
    SchemaManager schema_manager(dir->GetFileSystem(), dir->Str());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> initial_schema,
                         schema_manager.CreateTable(schema, /*partition_keys=*/{"tenant"},
                                                    /*primary_keys=*/{}, table_options));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<TestHelper> helper,
        TestHelper::Create(dir->Str(), table_options, /*is_streaming_mode=*/false));
    ASSERT_OK_AND_ASSIGN(
        std::unique_ptr<RecordBatch> batch,
        TestHelper::MakeRecordBatch(arrow::struct_(schema->fields()), R"([["secret", 1]])",
                                    /*partition_map=*/{{"tenant", "secret"}}, /*bucket=*/0,
                                    /*row_kinds=*/{}));
    ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0, std::nullopt));

    MockCatalogState::TableData table_data;
    ASSERT_OK_AND_ASSIGN(table_data.schema_json, initial_schema->ToJsonString());
    table_data.path = dir->Str();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/false));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1"] = table_data;
    }
    GlobalSystemTableContext context;
    context.catalog = catalog.get();
    context.fs = dir->GetFileSystem();
    PartitionsSystemTable partitions(context);
    ASSERT_OK_AND_ASSIGN(std::vector<GenericRow> rows, partitions.BuildRows());
    ASSERT_EQ(1u, rows.size());
    ASSERT_EQ("tenant=secret", rows[0].GetString(2).ToString());

    table_options[Options::QUERY_AUTH_ENABLED] = "true";
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableSchema> enabled_schema,
                         TableSchema::Create(/*schema_id=*/1, schema, /*partition_keys=*/{"tenant"},
                                             /*primary_keys=*/{}, table_options));
    ASSERT_OK_AND_ASSIGN(std::string enabled_json, enabled_schema->ToJsonString());

    // A disabled policy for the old location must not authorize the recreated table's location.
    auto old_dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(old_dir);
    MockCatalogState::TableData recreated = table_data;
    recreated.schema_json = enabled_json;
    recreated.id = "2";
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1"].path = old_dir->Str();
        state_->recreate_table_after_get = recreated;
    }
    ASSERT_OK_AND_ASSIGN(rows, partitions.BuildRows());
    ASSERT_TRUE(rows.empty());
    ASSERT_OK_AND_ASSIGN(rows, partitions.BuildRows());
    ASSERT_TRUE(rows.empty());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1"] = table_data;
    }

    // The published schema enables query auth before the catalog's schema catches up.
    ASSERT_OK(dir->GetFileSystem()->WriteFile(
        PathUtil::JoinPath(schema_manager.SchemaDirectory(), "schema-1"), enabled_json,
        /*overwrite=*/false));
    ASSERT_OK_AND_ASSIGN(rows, partitions.BuildRows());
    ASSERT_TRUE(rows.empty());
}

TEST_F(RestCatalogTest, QueryAuthRejectsColumnsReplacedOnlyInTheCatalog) {
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    auto schema =
        arrow::schema({arrow::field("f0", arrow::int32()), arrow::field("f1", arrow::utf8())});
    ASSERT_OK(SchemaManager(dir->GetFileSystem(), dir->Str())
                  .CreateTable(schema, /*partition_keys=*/{}, /*primary_keys=*/{}, /*options=*/{}));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog, CreateRestCatalog());
    ASSERT_OK(rest_catalog->CreateDatabase("db1", {}, false));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        MockCatalogState::TableData data;
        data.path = dir->Str();
        data.schema_json = R"({"fields": [{"id": 0, "name": "f0", "type": "INT"},)"
                           R"({"id": 1, "name": "f1", "type": "STRING"}], "partitionKeys": [],)"
                           R"("primaryKeys": [], "options": {"query-auth.enabled": "true"}})";
        state_->databases["db1"]["t1"] = data;
    }
    std::shared_ptr<Catalog> catalog(std::move(rest_catalog));
    auto new_scan =
        [&](const std::vector<std::string>& fields) -> Result<std::unique_ptr<TableScan>> {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<ScanContext> context,
                               ScanContextBuilder(dir->Str())
                                   .WithCatalog(catalog, Identifier("db1", "t1"))
                                   .SetReadFieldNames(fields)
                                   .Finish());
        return TableScan::Create(std::move(context));
    };
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> scan, new_scan({"f1"}));
    ASSERT_OK(scan->CreatePlan());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> scan_f0, new_scan({"f0"}));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1"].schema_json =
            R"({"fields": [{"id": 0, "name": "f0", "type": "INT"},)"
            R"({"id": 9, "name": "f1", "type": "STRING"}], "partitionKeys": [],)"
            R"("primaryKeys": [], "options": {"query-auth.enabled": "true"}})";
    }
    ASSERT_NOK_WITH_MSG(scan->CreatePlan(),
                        "Column 'f1' is field 1 in schema 0 the scan plans with, but "
                        "field 9 in catalog schema 0");
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> fresh_scan, new_scan({"f1"}));
    ASSERT_NOK_WITH_MSG(fresh_scan->CreatePlan(),
                        "Column 'f1' is field 9 in schema 0 the scan plans with, but "
                        "field 1 in the latest schema 0");

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->auth_filter = {
            R"({"kind": "LEAF", "transform": {"name": "FIELD_REF", "fieldRef": {"index": 1,)"
            R"("name": "f1", "type": "STRING"}}, "function": "IS_NOT_NULL", "literals": []})"};
    }
    ASSERT_NOK_WITH_MSG(scan_f0->CreatePlan(), "rules were bound to field 9");
}

TEST_F(RestCatalogTest, ScanOfABranchFollowsTheQueryAuthOfThatBranch) {
    std::unique_ptr<UniqueTestDirectory> dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    const std::map<std::string, std::string> table_options = {
        {Options::FILE_FORMAT, "orc"}, {Options::BUCKET, "1"}, {Options::BUCKET_KEY, "f0"}};
    auto schema = arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false),
                                 arrow::field("f1", arrow::utf8())});
    for (const std::string& branch : {std::string("main"), std::string("dev")}) {
        ASSERT_OK(
            SchemaManager(dir->GetFileSystem(), dir->Str(), branch)
                .CreateTable(schema, /*partition_keys=*/{}, /*primary_keys=*/{}, table_options));
    }
    for (const auto& [branch, rows] : std::vector<std::pair<std::string, std::string>>{
             {"main", R"([[1, "main-a"], [2, "main-b"]])"},
             {"dev", R"([[11, "dev-a"], [12, "dev-b"], [13, "dev-c"]])"}}) {
        std::map<std::string, std::string> options = table_options;
        if (branch != "main") {
            options[Options::BRANCH] = branch;
        }
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<TestHelper> helper,
                             TestHelper::Create(dir->Str(), options, /*is_streaming_mode=*/false));
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<RecordBatch> batch,
                             TestHelper::MakeRecordBatch(arrow::struct_(schema->fields()), rows,
                                                         /*partition_map=*/{}, /*bucket=*/0,
                                                         /*row_kinds=*/{}));
        ASSERT_OK(helper->WriteAndCommit(std::move(batch), /*commit_identifier=*/0, std::nullopt));
    }

    MockCatalogState::TableData dev_data;
    dev_data.schema_json =
        R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"},)"
        R"( {"id": 1, "name": "f1", "type": "STRING"}],)"
        R"( "partitionKeys": [], "primaryKeys": [], "options": {"query-auth.enabled": "true"}})";
    dev_data.path = dir->Str();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog, CreateRestCatalog());
    ASSERT_OK(rest_catalog->CreateDatabase("db1", {}, false));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1$branch_dev"] = dev_data;
        state_->auth_column_masking = {{"f1", R"({"name": "NULL"})"}};
        state_->auth_rules_by_table["t1$branch_dev"] = {
            {R"({"kind": "LEAF", "transform": {"name": "FIELD_REF", "fieldRef": {"index": 0,)"
             R"( "name": "f0", "type": "INT NOT NULL"}}, "function": "GREATER_THAN",)"
             R"( "literals": [11]})"},
            {{"f1", R"({"name": "SUBSTRING", "inputs": [{"index": 1, "name": "f1",)"
                    R"( "type": "STRING"}, 1, 3]})"}}};
    }
    std::shared_ptr<Catalog> catalog(std::move(rest_catalog));

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ScanContext> scan_context,
                         ScanContextBuilder(dir->Str())
                             .WithCatalog(catalog, Identifier("db1", "t1"))
                             .AddOption(Options::BRANCH, "dev")
                             .Finish());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableScan> scan,
                         TableScan::Create(std::move(scan_context)));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Plan> plan, scan->CreatePlan());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(std::vector<std::string>(
                      {fmt::format("/v1/{}/databases/db1/tables/t1$branch_dev/auth", kPrefix)}),
                  state_->auth_requests);
    }

    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> read_context,
                         ReadContextBuilder(dir->Str())
                             .WithCatalog(catalog, Identifier("db1", "t1"))
                             .AddOption(Options::BRANCH, "dev")
                             .Finish());
    ASSERT_EQ(Identifier("db1", "t1$branch_dev"), read_context->GetIdentifier().value());
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<TableRead> read,
                         TableRead::Create(std::move(read_context)));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<BatchReader> reader, read->CreateReader(plan->Splits()));
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<arrow::ChunkedArray> chunks,
                         ReadResultCollector::CollectResult(std::move(reader)));
    auto rows = checked_pointer_cast<arrow::StructArray>(
        arrow::Concatenate(chunks->chunks(), arrow::default_memory_pool()).ValueOrDie());
    ASSERT_TRUE(rows->GetFieldByName("f0")->Equals(
        *arrow::ipc::internal::json::ArrayFromJSON(arrow::int32(), "[12, 13]").ValueOrDie()))
        << rows->ToString();
    ASSERT_TRUE(rows->GetFieldByName("f1")->Equals(
        *arrow::ipc::internal::json::ArrayFromJSON(arrow::utf8(), R"(["dev", "dev"])")
             .ValueOrDie()))
        << rows->ToString();
}

TEST_F(RestCatalogTest, ReadRejectsAFallbackBranchProtectedOnlyByTheCatalog) {
    auto dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    auto schema = arrow::schema({arrow::field("f0", arrow::int32(), /*nullable=*/false)});
    for (const std::string branch : {"main", "dev"}) {
        ASSERT_OK(SchemaManager(dir->GetFileSystem(), dir->Str(), branch)
                      .CreateTable(schema, /*partition_keys=*/{}, /*primary_keys=*/{},
                                   {{Options::FILE_FORMAT, "orc"},
                                    {Options::BUCKET, "1"},
                                    {Options::BUCKET_KEY, "f0"}}));
    }
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog, CreateRestCatalog());
    ASSERT_OK(rest_catalog->CreateDatabase("db1", {}, false));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        for (const auto& [table, enabled] : std::vector<std::pair<std::string, std::string>>{
                 {"t1", "true"}, {"t1$branch_dev", "false"}}) {
            MockCatalogState::TableData data;
            data.path = dir->Str();
            data.schema_json =
                R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
                R"("partitionKeys": [], "primaryKeys": [], "options": {"query-auth.enabled": ")" +
                enabled + R"("}})";
            state_->databases["db1"][table] = data;
        }
    }
    std::shared_ptr<Catalog> catalog(std::move(rest_catalog));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<ReadContext> read_context,
                         ReadContextBuilder(dir->Str())
                             .WithCatalog(catalog, Identifier("db1", "t1"))
                             .WithBranch("dev")
                             .AddOption(Options::SCAN_FALLBACK_BRANCH, "main")
                             .Finish());
    ASSERT_NOK_WITH_MSG(TableRead::Create(std::move(read_context)),
                        "Cannot read fallback branch 'main', which enables 'query-auth.enabled'");
    for (const auto& [branch, message] : std::vector<std::pair<std::string, std::string>>{
             {"MAIN", "a catalog names branch 'MAIN' as it names the main branch"},
             {"dev$options", "a branch a catalog addresses cannot contain '$'"}}) {
        ASSERT_OK_AND_ASSIGN(read_context, ReadContextBuilder(dir->Str())
                                               .WithCatalog(catalog, Identifier("db1", "t1"))
                                               .WithBranch("dev")
                                               .AddOption(Options::SCAN_FALLBACK_BRANCH, branch)
                                               .Finish());
        ASSERT_NOK_WITH_MSG(TableRead::Create(std::move(read_context)), message);
    }
}

TEST_F(RestCatalogTest, AuthTableQueryParsesTheRules) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    MockCatalogState::TableData table_data;
    table_data.schema_json =
        R"({"fields": [{"id": 0, "name": "f1", "type": "STRING"}], "partitionKeys": [],)"
        R"( "primaryKeys": [], "options": {"query-auth.enabled": "true"}})";
    table_data.path = "wh1/db1.db/t1";
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1"] = table_data;
        state_->databases["db1"]["t1$branch_b1"] = table_data;
        state_->auth_column_masking = {{"f1", R"({"name": "NULL"})"}};
    }
    ASSERT_OK_AND_ASSIGN(
        std::shared_ptr<TableQueryAuthResult> result,
        catalog->AuthTableQuery(Identifier("db1", "t1$branch_b1"), std::vector<std::string>{"f1"}));
    ASSERT_EQ(std::set<std::string>({"f1"}), result->MaskedFields());
    ASSERT_EQ(nullptr, result->RowFilter());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(fmt::format("/v1/{}/databases/db1/tables/t1$branch_b1/auth", kPrefix),
                  state_->auth_requests.back());
        state_->auth_column_masking = {{"f1", R"({"name": "UPPER", "inputs": []})"}};
    }
    Status unknown = catalog->AuthTableQuery(Identifier("db1", "t1"), std::nullopt).status();
    ASSERT_TRUE(unknown.IsNotImplemented()) << unknown.ToString();
    ASSERT_NOK_WITH_MSG(catalog->AuthTableQuery(Identifier("db1", "t1$files"), std::nullopt),
                        "authTable");

    table_data.is_external = true;
    size_t auth_requests = 0;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["external"] = table_data;
        auth_requests = state_->auth_requests.size();
    }
    ASSERT_OK_AND_ASSIGN(result,
                         catalog->AuthTableQuery(Identifier("db1", "external"), std::nullopt));
    ASSERT_FALSE(result->HasRules());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(auth_requests, state_->auth_requests.size());
    }
    ASSERT_NOK(catalog->AuthTableQuery(Identifier("db1", "missing"), std::nullopt));
}

TEST_F(RestCatalogTest, AuthTableQueryRetriesAnUnavailableServerButNotARefusal) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog,
                         CreateRestCatalog(FastRetryConfig()));
    MockCatalogState::TableData table_data;
    table_data.schema_json =
        R"({"fields": [{"id": 0, "name": "f1", "type": "STRING"}], "partitionKeys": [],)"
        R"( "primaryKeys": [], "options": {"query-auth.enabled": "true"}})";
    table_data.path = "wh1/db1.db/t1";
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1$branch_b1"] = table_data;
        state_->auth_column_masking = {{"f1", R"({"name": "NULL"})"}};
        state_->auth_error_codes = {503};
    }
    const Identifier identifier("db1", "t1$branch_b1");
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<TableQueryAuthResult> result,
                         catalog->AuthTableQuery(identifier, std::vector<std::string>{"f1"}));
    ASSERT_EQ(std::set<std::string>({"f1"}), result->MaskedFields());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        const std::string path =
            fmt::format("/v1/{}/databases/db1/tables/t1$branch_b1/auth", kPrefix);
        ASSERT_EQ(std::vector<std::string>({path, path}), state_->auth_requests);
        ASSERT_EQ(state_->auth_request_bodies[0], state_->auth_request_bodies[1]);
        ASSERT_OK_AND_ASSIGN(AuthTableQueryRequest sent,
                             AuthTableQueryRequest::FromJsonString(state_->auth_request_bodies[1]));
        ASSERT_TRUE(sent.GetSelect());
        ASSERT_EQ(std::vector<std::string>({"f1"}), sent.GetSelect().value());
        state_->auth_error_codes = {403};
    }
    ASSERT_NOK_WITH_MSG(catalog->AuthTableQuery(identifier, std::vector<std::string>{"f1"}),
                        "forbidden");
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(3u, state_->auth_requests.size());
    }
}

TEST_F(RestCatalogTest, CommitSnapshot) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, false));
    Identifier identifier("db1", "t1");
    ASSERT_OK(CreateSampleTable(catalog.get(), identifier));

    ASSERT_TRUE(catalog->SupportsVersionManagement());

    Snapshot snapshot = BuildTestSnapshot(2);
    std::vector<PartitionStatistics> statistics = {
        PartitionStatistics({{"dt", "20240101"}}, 1, 541, 1, 1724090888743, -1)};

    ASSERT_OK_AND_ASSIGN(bool success,
                         catalog->CommitSnapshot(identifier, "table-uuid", "base-snapshot-uuid",
                                                 snapshot, statistics));
    ASSERT_TRUE(success);

    std::string commit_body;
    std::string commit_table;
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        commit_body = state_->last_commit_body;
        commit_table = state_->last_commit_table;
    }
    ASSERT_EQ("t1", commit_table);
    ASSERT_OK_AND_ASSIGN(CommitTableRequest request,
                         CommitTableRequest::FromJsonString(commit_body));
    ASSERT_EQ(request.GetTableId(), std::optional<std::string>("table-uuid"));
    ASSERT_EQ(request.GetBaseSnapshotUuid(), std::optional<std::string>("base-snapshot-uuid"));
    ASSERT_EQ(request.GetSnapshot().Id(), 2);
    ASSERT_EQ(request.GetStatistics(), statistics);

    MockCatalogState::TableData branch_data;
    branch_data.schema_json = R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
                              R"( "partitionKeys": [], "primaryKeys": [], "options": {}})";
    branch_data.path = "wh1/db1.db/t1";
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1$branch_b1"] = branch_data;
        state_->last_commit_table.clear();
        state_->last_commit_body.clear();
    }
    ASSERT_OK_AND_ASSIGN(bool branch_success,
                         catalog->CommitSnapshot(Identifier("db1", "t1$branch_b1"), std::nullopt,
                                                 std::nullopt, snapshot, statistics));
    ASSERT_TRUE(branch_success);
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ("t1$branch_b1", state_->last_commit_table);
    }

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->last_commit_table.clear();
    }
    ASSERT_OK_AND_ASSIGN(bool main_success,
                         catalog->CommitSnapshot(Identifier("db1", "t1$branch_main"), std::nullopt,
                                                 std::nullopt, snapshot, statistics));
    ASSERT_TRUE(main_success);
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ("t1", state_->last_commit_table);
    }
}

TEST_F(RestCatalogTest, LoadSnapshot) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, false));
    Identifier identifier("db1", "t1");
    ASSERT_OK(CreateSampleTable(catalog.get(), identifier));

    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> empty, catalog->LoadSnapshot(identifier));
    ASSERT_FALSE(empty.has_value());

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->null_snapshot_response = true;
    }
    ASSERT_OK_AND_ASSIGN(empty, catalog->LoadSnapshot(identifier));
    ASSERT_FALSE(empty.has_value());

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->null_snapshot_response = false;
        state_->current_snapshot = SnapshotJson(7);
    }
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> loaded, catalog->LoadSnapshot(identifier));
    ASSERT_TRUE(loaded.has_value());
    ASSERT_EQ(loaded.value().Id(), 7);
    ASSERT_EQ(loaded.value().BaseManifestList(), "bml");
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ("t1", state_->last_snapshot_table);
    }

    MockCatalogState::TableData branch_data;
    branch_data.schema_json = R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
                              R"( "partitionKeys": [], "primaryKeys": [], "options": {}})";
    branch_data.path = "wh1/db1.db/t1";
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1$branch_b1"] = branch_data;
    }
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> branch_snapshot,
                         catalog->LoadSnapshot(Identifier("db1", "t1$branch_b1")));
    ASSERT_TRUE(branch_snapshot.has_value());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ("t1$branch_b1", state_->last_snapshot_table);
    }
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> main_snapshot,
                         catalog->LoadSnapshot(Identifier("db1", "t1$branch_main")));
    ASSERT_TRUE(main_snapshot.has_value());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ("t1", state_->last_snapshot_table);
    }

    Status missing = catalog->LoadSnapshot(Identifier("db1", "t9")).status();
    ASSERT_TRUE(missing.IsNotExist()) << missing.ToString();

    ASSERT_NOK_WITH_MSG(catalog->LoadSnapshot(Identifier("db1", "t1$snapshots")),
                        "Cannot 'loadSnapshot' for system table");
}

TEST_F(RestCatalogTest, CommitSnapshotErrors) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, false));
    Identifier identifier("db1", "t1");
    ASSERT_OK(CreateSampleTable(catalog.get(), identifier));

    Snapshot snapshot = BuildTestSnapshot(2);
    std::vector<PartitionStatistics> statistics;

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->refuse_commit = true;
    }
    ASSERT_OK_AND_ASSIGN(bool refused,
                         catalog->CommitSnapshot(identifier, "table-uuid", "base-snapshot-uuid",
                                                 snapshot, statistics));
    ASSERT_FALSE(refused);
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->refuse_commit = false;
    }

    Status missing = catalog
                         ->CommitSnapshot(Identifier("db1", "t9"), std::nullopt, std::nullopt,
                                          snapshot, statistics)
                         .status();
    ASSERT_TRUE(missing.IsNotExist()) << missing.ToString();

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->break_commit_response = true;
    }
    ASSERT_NOK_WITH_MSG(
        catalog->CommitSnapshot(identifier, "table-uuid", std::nullopt, snapshot, statistics),
        "failed to deserialize the response");
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->break_commit_response = false;
    }

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->commit_response_without_outcome = true;
    }
    ASSERT_NOK_WITH_MSG(
        catalog->CommitSnapshot(identifier, "table-uuid", std::nullopt, snapshot, statistics),
        "failed to deserialize the response");
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->commit_response_without_outcome = false;
    }

    ASSERT_NOK_WITH_MSG(catalog->CommitSnapshot(Identifier("db1", "t1$snapshots"), std::nullopt,
                                                std::nullopt, snapshot, statistics),
                        "Cannot 'commitSnapshot' for system table");
}

namespace {
Result<std::vector<std::shared_ptr<CommitMessage>>> ReadFixtureCommitMessages(
    const std::shared_ptr<FileSystem>& fs) {
    std::string bytes;
    PAIMON_RETURN_NOT_OK(
        fs->ReadFile(paimon::test::GetDataDir() +
                         "/orc/append_09.db/append_09/commit_messages/commit_messages-01",
                     &bytes));
    return CommitMessage::DeserializeList(3, bytes.data(), bytes.size(), GetDefaultPool());
}
}  // namespace

class RestCatalogCommitRecoveryTest : public RestCatalogTest,
                                      public ::testing::WithParamInterface<int32_t> {};

TEST_P(RestCatalogCommitRecoveryTest, CommitAcceptedThenLostRecoversAfterRestart) {
    std::unique_ptr<UniqueTestDirectory> dir = UniqueTestDirectory::Create();
    ASSERT_TRUE(dir);
    MockCatalogState::TableData table_data;
    table_data.schema_json = R"({"fields": [{"id": 0, "name": "f0", "type": "STRING"},)"
                             R"( {"id": 1, "name": "f1", "type": "INT"},)"
                             R"( {"id": 2, "name": "f2", "type": "INT"},)"
                             R"( {"id": 3, "name": "f3", "type": "DOUBLE"}],)"
                             R"( "partitionKeys": ["f1"], "primaryKeys": [],)"
                             R"( "options": {"file.format": "orc", "manifest.format": "avro"}})";
    table_data.path = dir->Str();
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> rest_catalog,
                         CreateRestCatalog(FastRetryConfig()));
    ASSERT_OK(rest_catalog->CreateDatabase("db1", {}, false));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->databases["db1"]["t1"] = table_data;
        state_->accept_commit_then_report_unavailable = true;
        state_->accepted_commit_response_code = GetParam();
        state_->commit_requests = 0;
    }
    Identifier identifier("db1", "t1");
    RestCatalog* raw_catalog = rest_catalog.get();
    std::shared_ptr<Catalog> catalog(std::move(rest_catalog));

    auto create_commit = [&]() -> Result<std::unique_ptr<FileStoreCommit>> {
        CommitContextBuilder builder(dir->Str(), "commit-user");
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<CommitContext> context,
                               builder.WithCatalog(catalog, identifier).Finish());
        return FileStoreCommit::Create(std::move(context));
    };
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, create_commit());

    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs,
                         ReadFixtureCommitMessages(dir->GetFileSystem()));
    ASSERT_GT(msgs.size(), 0u);
    ASSERT_NOK_WITH_MSG(commit->Commit(msgs, 7), "call FilterAndCommit");
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(1, state_->commit_requests);
    }

    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> held, raw_catalog->LoadSnapshot(identifier));
    ASSERT_TRUE(held.has_value());
    ASSERT_EQ(held.value().Id(), 1);
    ASSERT_EQ(held.value().CommitIdentifier(), 7);
    ASSERT_EQ(held.value().CommitUser(), "commit-user");
    for (const std::string& manifest_list :
         {held.value().BaseManifestList(), held.value().DeltaManifestList()}) {
        ASSERT_OK_AND_ASSIGN(bool exist, dir->GetFileSystem()->Exists(PathUtil::JoinPath(
                                             dir->Str(), "manifest/" + manifest_list)));
        ASSERT_TRUE(exist) << manifest_list;
    }

    std::map<int64_t, std::vector<std::shared_ptr<CommitMessage>>> inputs;
    inputs[7] = msgs;
    commit.reset();
    ASSERT_OK_AND_ASSIGN(commit, create_commit());
    ASSERT_OK_AND_ASSIGN(int32_t again, commit->FilterAndCommit(inputs, 10));
    ASSERT_EQ(0, again);
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> recovered, raw_catalog->LoadSnapshot(identifier));
    ASSERT_EQ(recovered, held);
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(1, state_->commit_requests);
        state_->accept_commit_then_report_unavailable = false;
    }
}

INSTANTIATE_TEST_SUITE_P(UncertainResponses, RestCatalogCommitRecoveryTest,
                         ::testing::Values(200, 204, 307, 429, 503),
                         [](const ::testing::TestParamInfo<int32_t>& info) {
                             return fmt::format("Http{}", info.param);
                         });

TEST_F(RestCatalogTest, CommitTakenThenReportedUnavailableIsNotReplayed) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog,
                         CreateRestCatalog(FastRetryConfig()));
    ASSERT_OK(catalog->CreateDatabase("db1", {}, false));
    Identifier identifier("db1", "t1");
    ASSERT_OK(CreateSampleTable(catalog.get(), identifier));

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->accept_commit_then_report_unavailable = true;
        state_->commit_requests = 0;
    }
    const Snapshot taken = BuildTestSnapshot(2, "snapshot-uuid-2");
    Status unavailable =
        catalog->CommitSnapshot(identifier, "table-uuid", "base-snapshot-uuid", taken, {}).status();
    ASSERT_FALSE(unavailable.ok()) << "a 503 must not read as a refusal";
    ASSERT_TRUE(unavailable.IsIOError()) << unavailable.ToString();
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(1, state_->commit_requests);
    }

    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> held, catalog->LoadSnapshot(identifier));
    ASSERT_TRUE(held.has_value());
    ASSERT_EQ(held.value().Id(), 2);
    ASSERT_EQ(held.value().Uuid(), std::optional<std::string>("snapshot-uuid-2"));

    ASSERT_OK_AND_ASSIGN(bool replayed, catalog->CommitSnapshot(identifier, "table-uuid",
                                                                "base-snapshot-uuid", taken, {}));
    ASSERT_FALSE(replayed);

    ASSERT_OK_AND_ASSIGN(bool rebased,
                         catalog->CommitSnapshot(identifier, "table-uuid", "snapshot-uuid-2",
                                                 BuildTestSnapshot(3, "snapshot-uuid-3"), {}));
    ASSERT_TRUE(rebased);
    ASSERT_OK_AND_ASSIGN(std::optional<Snapshot> now_held, catalog->LoadSnapshot(identifier));
    ASSERT_TRUE(now_held.has_value());
    ASSERT_EQ(now_held.value().Id(), 3);
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(3, state_->commit_requests);
        state_->accept_commit_then_report_unavailable = false;
    }
}

TEST_F(RestCatalogTest, CommitLockAddressesTheTableOrBranch) {
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestCatalog> catalog, CreateRestCatalog());
    ASSERT_OK(catalog->CreateDatabase("db1", {}, false));
    Identifier identifier("db1", "t1");
    ASSERT_OK(CreateSampleTable(catalog.get(), identifier));
    ASSERT_OK_AND_ASSIGN(CoreOptions options,
                         CoreOptions::FromMap({{Options::FILE_SYSTEM, "local"},
                                               {Options::FILE_FORMAT, "mock_format"},
                                               {Options::REST_COMMIT_LOCK_ENABLED, "true"},
                                               {Options::REST_COMMIT_ACQUIRE_LOCK, "true"}}));
    ASSERT_NOK_WITH_MSG(catalog->CreateCommitLock(Identifier("db1", "t1$snapshots"), "table-uuid",
                                                  "commit-user", options),
                        "Cannot 'createCommitLock' for system table");

    MockCatalogState::TableData branch_data;
    branch_data.schema_json = R"({"fields": [{"id": 0, "name": "f0", "type": "INT NOT NULL"}],)"
                              R"( "partitionKeys": [], "primaryKeys": [], "options": {}})";
    branch_data.path = "wh1/db1.db/t1";
    {
        std::lock_guard<std::mutex> guard(state_->mutex);
        state_->databases["db1"]["t1$branch_b1"] = branch_data;
    }
    struct Case {
        Identifier identifier;
        std::string served_table;
    };
    for (const Case& lease_case :
         {Case{identifier, "t1"}, Case{Identifier("db1", "t1$branch_b1"), "t1$branch_b1"},
          Case{Identifier("db1", "t1$branch_main"), "t1"}}) {
        SCOPED_TRACE(lease_case.identifier.ToString());
        size_t requests_before = 0;
        {
            std::lock_guard<std::mutex> guard(state_->mutex);
            requests_before = state_->lock_requests.size();
        }
        ASSERT_OK_AND_ASSIGN(
            std::unique_ptr<CommitLock> lock,
            catalog->CreateCommitLock(lease_case.identifier, "table-uuid", "commit-user", options));
        ASSERT_TRUE(lock);
        ASSERT_OK_AND_ASSIGN(std::unique_ptr<CommitLockScope> scope, lock->Acquire());
        ASSERT_OK(scope->EnsureValid());
        std::lock_guard<std::mutex> guard(state_->mutex);
        ASSERT_EQ(requests_before + 1, state_->lock_requests.size());
        ASSERT_EQ(lease_case.served_table, state_->lock_tables.back());
        ASSERT_EQ("table-uuid", state_->lock_requests.back().GetTableId());
        ASSERT_EQ("commit-user", state_->lock_requests.back().GetCommitUser());
    }
}

class RestCatalogCommitLeaseTest : public RestCatalogTest {
 protected:
    void SetUp() override {
        RestCatalogTest::SetUp();
        dir_ = UniqueTestDirectory::Create();
        ASSERT_TRUE(dir_);
    }

    Result<std::shared_ptr<Catalog>> CreateCatalogServingTable(bool lock_enabled) {
        std::string lock_option = lock_enabled ? R"(, "rest.commit.lock-enabled": "true")" : "";
        MockCatalogState::TableData table_data;
        table_data.schema_json = R"({"fields": [{"id": 0, "name": "f0", "type": "STRING"},)"
                                 R"( {"id": 1, "name": "f1", "type": "INT"},)"
                                 R"( {"id": 2, "name": "f2", "type": "INT"},)"
                                 R"( {"id": 3, "name": "f3", "type": "DOUBLE"}],)"
                                 R"( "partitionKeys": ["f1"], "primaryKeys": [],)"
                                 R"( "options": {"file.format": "orc", "manifest.format": "avro")" +
                                 lock_option + "}}";
        table_data.path = dir_->Str();
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<RestCatalog> catalog,
                               CreateRestCatalog(FastRetryConfig()));
        PAIMON_RETURN_NOT_OK(catalog->CreateDatabase("db1", {}, /*ignore_if_exists=*/true));
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            state_->databases["db1"]["t1"] = table_data;
        }
        return std::shared_ptr<Catalog>(std::move(catalog));
    }

    Result<std::unique_ptr<FileStoreCommit>> CreateCommit(
        const std::shared_ptr<Catalog>& catalog, const std::optional<std::string>& table_id,
        const std::map<std::string, std::string>& options) {
        CommitContextBuilder builder(dir_->Str(), "commit-user");
        builder.WithCatalog(catalog, Identifier("db1", "t1"));
        if (table_id) {
            builder.WithTableId(table_id.value());
        }
        for (const auto& [key, value] : options) {
            builder.AddOption(key, value);
        }
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<CommitContext> context, builder.Finish());
        return FileStoreCommit::Create(std::move(context));
    }

    std::vector<std::string> TableEvents() {
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->table_events;
    }

    size_t LockRequests() {
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->lock_requests.size();
    }

    void AssertNoManifestsLeft() {
        std::shared_ptr<FileSystem> fs = dir_->GetFileSystem();
        const std::string manifest_dir = PathUtil::JoinPath(dir_->Str(), "manifest");
        ASSERT_OK_AND_ASSIGN(bool manifest_dir_exists, fs->Exists(manifest_dir));
        if (manifest_dir_exists) {
            std::vector<BasicFileStatus> manifests;
            ASSERT_OK(fs->ListDir(manifest_dir, &manifests));
            ASSERT_TRUE(manifests.empty()) << manifests.size();
        }
    }

    std::unique_ptr<UniqueTestDirectory> dir_;
};

TEST_F(RestCatalogCommitLeaseTest, LeaseIsAcquiredBeforeTheHeadAndAgainAfterAConflict) {
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Catalog> catalog,
                         CreateCatalogServingTable(/*lock_enabled=*/true));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         CreateCommit(catalog, "1",
                                      {{Options::REST_COMMIT_ACQUIRE_LOCK, "true"},
                                       {Options::COMMIT_MIN_RETRY_WAIT, "1ms"}}));
    ASSERT_EQ(0u, LockRequests());
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->refused_commits_left = 1;
        state_->table_events.clear();
    }
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs,
                         ReadFixtureCommitMessages(dir_->GetFileSystem()));
    ASSERT_OK(commit->Commit(msgs, 7));

    std::vector<std::string> events = TableEvents();
    std::vector<std::string> leases_and_commits;
    bool leased = false;
    bool head_read_under_lease = false;
    for (const std::string& event : events) {
        if (event == "snapshot") {
            head_read_under_lease = head_read_under_lease || leased;
            continue;
        }
        leases_and_commits.push_back(event);
        if (event == "acquire") {
            leased = true;
            head_read_under_lease = false;
        } else if (event == "commit") {
            ASSERT_TRUE(leased && head_read_under_lease)
                << fmt::format("{}", fmt::join(events, ","));
            leased = false;
        }
    }
    ASSERT_EQ((std::vector<std::string>{"acquire", "commit", "acquire", "commit"}),
              leases_and_commits);

    std::lock_guard<std::mutex> lock(state_->mutex);
    ASSERT_EQ(2u, state_->lock_requests.size());
    for (size_t i = 0; i < state_->lock_requests.size(); ++i) {
        ASSERT_EQ("t1", state_->lock_tables[i]);
        ASSERT_EQ("1", state_->lock_requests[i].GetTableId());
        ASSERT_EQ("commit-user", state_->lock_requests[i].GetCommitUser());
    }
    ASSERT_OK_AND_ASSIGN(CommitTableRequest published,
                         CommitTableRequest::FromJsonString(state_->last_commit_body));
    ASSERT_EQ(std::optional<std::string>("1"), published.GetTableId());
    ASSERT_EQ("commit-user", published.GetSnapshot().CommitUser());
}

TEST_F(RestCatalogCommitLeaseTest, LeaseNeedsBothOptionsAndTheTableUuid) {
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Catalog> catalog,
                         CreateCatalogServingTable(/*lock_enabled=*/true));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit, CreateCommit(catalog, "1", {}));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs,
                         ReadFixtureCommitMessages(dir_->GetFileSystem()));
    ASSERT_OK(commit->Commit(msgs, 7));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(1, state_->commit_requests);
    }
    ASSERT_NOK_WITH_MSG(
        CreateCommit(catalog, std::nullopt, {{Options::REST_COMMIT_ACQUIRE_LOCK, "true"}}),
        "requires the table UUID");

    ASSERT_OK_AND_ASSIGN(catalog, CreateCatalogServingTable(/*lock_enabled=*/false));
    Status refused =
        CreateCommit(catalog, "1", {{Options::REST_COMMIT_ACQUIRE_LOCK, "true"}}).status();
    ASSERT_TRUE(refused.IsInvalid()) << refused.ToString();
    ASSERT_NOK_WITH_MSG(refused,
                        "rest.commit.acquire-lock requires rest.commit.lock-enabled on the table.");
    ASSERT_EQ(0u, LockRequests());
}

TEST_F(RestCatalogCommitLeaseTest, ContendedLeaseIsAwaitedUntilCommitTimeout) {
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Catalog> catalog,
                         CreateCatalogServingTable(/*lock_enabled=*/true));
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs,
                         ReadFixtureCommitMessages(dir_->GetFileSystem()));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         CreateCommit(catalog, "1",
                                      {{Options::REST_COMMIT_ACQUIRE_LOCK, "true"},
                                       {Options::COMMIT_MAX_RETRIES, "0"}}));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->contended_acquires = 2;
    }
    ASSERT_OK(commit->Commit(msgs, 7));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ASSERT_EQ(3u, state_->lock_requests.size());
        ASSERT_EQ(1, state_->commit_requests);
    }

    ASSERT_OK_AND_ASSIGN(commit, CreateCommit(catalog, "1",
                                              {{Options::REST_COMMIT_ACQUIRE_LOCK, "true"},
                                               {Options::COMMIT_TIMEOUT, "0ms"},
                                               {Options::COMMIT_MAX_RETRIES, "0"}}));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->contended_acquires = 1000;
    }
    Status failed = commit->Commit(msgs, 8);
    ASSERT_NOK_WITH_MSG(failed, "could not acquire commit lock");
    ASSERT_NOK_WITH_MSG(failed, "timed out acquiring the commit lock");
    std::lock_guard<std::mutex> lock(state_->mutex);
    ASSERT_EQ(4u, state_->lock_requests.size());
    ASSERT_EQ(1, state_->commit_requests);
}

TEST_F(RestCatalogCommitLeaseTest, LeaseExpiredLocallyBeforePublicationSendsNoCommit) {
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Catalog> catalog,
                         CreateCatalogServingTable(/*lock_enabled=*/true));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         CreateCommit(catalog, "1",
                                      {{Options::REST_COMMIT_ACQUIRE_LOCK, "true"},
                                       {Options::COMMIT_MAX_RETRIES, "1"},
                                       {Options::COMMIT_MIN_RETRY_WAIT, "1ms"}}));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->lease_millis = 60;
        state_->snapshot_delay_millis = 200;
        state_->table_events.clear();
    }
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs,
                         ReadFixtureCommitMessages(dir_->GetFileSystem()));
    Status failed = commit->Commit(msgs, 7);
    ASSERT_TRUE(failed.IsInvalid()) << failed.ToString();
    ASSERT_NOK_WITH_MSG(failed, "the commit lock was lost before publishing");
    ASSERT_NOK_WITH_MSG(failed, "is no longer usable");
    ASSERT_NOK_WITH_MSG(failed, "expired locally");
    ASSERT_EQ(std::string::npos, failed.ToString().find("commit conflicts")) << failed.ToString();
    std::vector<std::string> events = TableEvents();
    ASSERT_EQ(2, std::count(events.begin(), events.end(), std::string("acquire")));
    ASSERT_EQ(0, std::count(events.begin(), events.end(), std::string("commit")));
    AssertNoManifestsLeft();
}

TEST_F(RestCatalogCommitLeaseTest, RenewalRefusedBeforePublicationSendsNoCommit) {
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Catalog> catalog,
                         CreateCatalogServingTable(/*lock_enabled=*/true));
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileStoreCommit> commit,
                         CreateCommit(catalog, "1",
                                      {{Options::REST_COMMIT_ACQUIRE_LOCK, "true"},
                                       {Options::COMMIT_MAX_RETRIES, "0"}}));
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->lease_millis = 900;
        state_->lose_on_renew = true;
        state_->snapshot_delay_millis = 600;
        state_->get_table_delay_millis = 100;
        state_->table_events.clear();
    }
    ASSERT_OK_AND_ASSIGN(std::vector<std::shared_ptr<CommitMessage>> msgs,
                         ReadFixtureCommitMessages(dir_->GetFileSystem()));
    Status failed = commit->Commit(msgs, 7);
    ASSERT_TRUE(failed.IsInvalid()) << failed.ToString();
    ASSERT_NOK_WITH_MSG(failed, "the commit lock was lost before publishing");
    ASSERT_NOK_WITH_MSG(failed, "is no longer usable: the commit lease has expired");
    ASSERT_EQ(std::string::npos, failed.ToString().find("expired locally")) << failed.ToString();
    std::vector<std::string> events = TableEvents();
    ASSERT_EQ(1, std::count(events.begin(), events.end(), std::string("acquire")));
    ASSERT_EQ(1, std::count(events.begin(), events.end(), std::string("renew")));
    ASSERT_EQ(0, std::count(events.begin(), events.end(), std::string("commit")));
    AssertNoManifestsLeft();
}

TEST(RestApiErrorTest, ErrorToStatus) {
    RestHttpClient::Response response;
    response.code = 404;
    response.body = R"({"message": "no table", "resourceType": "TABLE", "resourceName": "t1"})";
    response.headers["x-request-id"] = "req-123";
    Status status = RestApi::ErrorToStatus(response);
    ASSERT_TRUE(status.IsNotExist());
    ASSERT_NOK_WITH_MSG(status, "requestId:req-123");
    ASSERT_NE(status.detail(), nullptr);
    ASSERT_STREQ(status.detail()->type_id(), RestErrorDetail::kTypeId);
    ASSERT_EQ(static_cast<const RestErrorDetail*>(status.detail().get())->GetResourceType(),
              ErrorResponse::kResourceTypeTable);

    response.body = R"({"message": "no snapshot", "resourceType": "SNAPSHOT",)"
                    R"( "resourceName": "t1"})";
    Status snapshot_status = RestApi::ErrorToStatus(response);
    ASSERT_TRUE(snapshot_status.IsNotExist());
    ASSERT_EQ(
        static_cast<const RestErrorDetail*>(snapshot_status.detail().get())->GetResourceType(),
        ErrorResponse::kResourceTypeSnapshot);

    response.body = R"({"message": "boom"})";
    Status plain = RestApi::ErrorToStatus(response);
    ASSERT_TRUE(
        static_cast<const RestErrorDetail*>(plain.detail().get())->GetResourceType().empty());
    response.body = R"({"message": "no table", "resourceType": "TABLE", "resourceName": "t1"})";

    response.code = 409;
    Status exist_status = RestApi::ErrorToStatus(response);
    ASSERT_TRUE(exist_status.IsExist());

    response.code = 501;
    response.body = "";
    ASSERT_TRUE(RestApi::ErrorToStatus(response).IsNotImplemented());

    // a body that is not an error object at all is reported as such, since the body
    // itself is never echoed
    response.code = 500;
    response.body = "not-a-json";
    Status unparsable = RestApi::ErrorToStatus(response);
    ASSERT_NOK_WITH_MSG(unparsable, "server error");
    ASSERT_NOK_WITH_MSG(unparsable, "unparsable error response body (http status 500)");
    ASSERT_EQ(std::string::npos, unparsable.ToString().find("not-a-json")) << unparsable.ToString();

    // the code of the error body wins over the http status when they disagree (e.g. a
    // gateway rewriting the status)
    response.code = 500;
    response.body = R"({"message": "gone", "code": 404})";
    ASSERT_TRUE(RestApi::ErrorToStatus(response).IsNotExist());

    // an error object without a message is told apart from an unparsable body, and the
    // resource info is kept
    response.code = 404;
    response.body = R"({"resourceType": "TABLE", "resourceName": "t1"})";
    Status empty_message = RestApi::ErrorToStatus(response);
    ASSERT_NOK_WITH_MSG(empty_message, "empty error message (http status 404)");
    ASSERT_NOK_WITH_MSG(empty_message, "resource name: t1");

    // server messages that may embed secrets are redacted as a whole
    response.code = 400;
    response.body = R"({"message": "bad option password=abc123", "code": 400})";
    Status redacted = RestApi::ErrorToStatus(response);
    ASSERT_TRUE(redacted.IsInvalid()) << redacted.ToString();
    ASSERT_TRUE(redacted.ToString().find("abc123") == std::string::npos) << redacted.ToString();
    ASSERT_NOK_WITH_MSG(redacted, "******");

    // any header carrying a request id is used when x-request-id is absent
    response.code = 404;
    response.body = "";
    response.headers.clear();
    response.headers["x-amz-request-id"] = "amz-1";
    Status fallback = RestApi::ErrorToStatus(response);
    ASSERT_NOK_WITH_MSG(fallback, "requestId:amz-1");

    // the "unknown" placeholder is not a real request id
    response.headers.clear();
    response.headers["x-request-id"] = "unknown";
    Status unknown_id = RestApi::ErrorToStatus(response);
    ASSERT_TRUE(unknown_id.ToString().find("requestId") == std::string::npos)
        << unknown_id.ToString();

    // 401/403 map to IOError; the mapped code is carried as a status detail so
    // callers can distinguish them
    response.headers.clear();
    response.code = 401;
    Status not_authorized = RestApi::ErrorToStatus(response);
    ASSERT_NOK_WITH_MSG(not_authorized, "not authorized");
    ASSERT_NE(nullptr, not_authorized.detail());
    ASSERT_EQ(std::string(RestErrorDetail::kTypeId), not_authorized.detail()->type_id());
    ASSERT_EQ(401, checked_pointer_cast<RestErrorDetail>(not_authorized.detail())->GetCode());
    response.code = 403;
    Status forbidden = RestApi::ErrorToStatus(response);
    ASSERT_NOK_WITH_MSG(forbidden, "forbidden");
    ASSERT_EQ(403, checked_pointer_cast<RestErrorDetail>(forbidden.detail())->GetCode());

    // 503 and the codes without an own mapping (e.g. 429) become IOError with a
    // message naming the code
    response.code = 503;
    ASSERT_NOK_WITH_MSG(RestApi::ErrorToStatus(response), "service unavailable");
    response.code = 429;
    ASSERT_NOK_WITH_MSG(RestApi::ErrorToStatus(response), "rest request failed with code 429");
    response.code = 418;
    ASSERT_NOK_WITH_MSG(RestApi::ErrorToStatus(response), "rest request failed with code 418");

    response.code = 302;
    Status signed_redirect = RestApi::ErrorToStatus(response, /*follow_redirects=*/false);
    ASSERT_NOK_WITH_MSG(signed_redirect, "redirect status 302");
    ASSERT_NOK_WITH_MSG(signed_redirect, "not followed for signed requests");
    ASSERT_EQ(302, checked_pointer_cast<RestErrorDetail>(signed_redirect.detail())->GetCode());
}

TEST(RestApiErrorTest, MalformedSuccessBodyFails) {
    // a 200 response whose body is not the expected json must fail, not crash or
    // return partial data
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<MockRestServer> server,
                         MockRestServer::Start([](const MockRestServer::Request& request) {
                             MockRestServer::Response response;
                             response.body = "not-a-json";
                             return response;
                         }));
    std::map<std::string, std::string> options = {
        {CatalogOptions::URI, server->GetBaseUri()},
        {CatalogOptions::TOKEN_PROVIDER, "bear"},
        {CatalogOptions::TOKEN, kToken},
    };
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestApi> api,
                         RestApi::Create(options, "", /*config_required=*/false));
    Status list_status = api->ListDatabases().status();
    ASSERT_NOK(list_status);
    // the body is not echoed into the error: a successful response may contain
    // credentials
    ASSERT_EQ(std::string::npos, list_status.ToString().find("not-a-json"))
        << list_status.ToString();
    ASSERT_NOK(api->GetTable(Identifier("db1", "t1")).status());

    Status config_status = RestApi::Create(options, "", /*config_required=*/true).status();
    ASSERT_NOK(config_status);
    ASSERT_EQ(std::string::npos, config_status.ToString().find("not-a-json"))
        << config_status.ToString();
}

TEST(RestApiErrorTest, PagedListingStopsOnEmptyPageWithToken) {
    // a server that keeps returning a page token with no data must not loop forever
    std::atomic<int32_t> request_count{0};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<MockRestServer> server,
                         MockRestServer::Start([&](const MockRestServer::Request& request) {
                             request_count++;
                             MockRestServer::Response response;
                             response.body = R"({"databases":[],"nextPageToken":"more"})";
                             return response;
                         }));
    std::map<std::string, std::string> options = {
        {CatalogOptions::URI, server->GetBaseUri()},
        {CatalogOptions::TOKEN_PROVIDER, "bear"},
        {CatalogOptions::TOKEN, kToken},
    };
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestApi> api,
                         RestApi::Create(options, "", /*config_required=*/false));
    ASSERT_OK_AND_ASSIGN(std::vector<std::string> databases, api->ListDatabases());
    ASSERT_TRUE(databases.empty());
    ASSERT_EQ(1, request_count.load());
}

TEST(RestApiTest, AuthTableQuery) {
    std::mutex mutex;
    std::vector<MockRestServer::Request> requests;
    std::atomic<int32_t> response_code{200};
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<MockRestServer> server,
                         MockRestServer::Start([&](const MockRestServer::Request& request) {
                             {
                                 std::lock_guard<std::mutex> guard(mutex);
                                 requests.push_back(request);
                             }
                             MockRestServer::Response response;
                             response.code = response_code.load();
                             if (response.code == 200) {
                                 response.body =
                                     R"({"filter": ["f1", "f2"], "columnMasking": {"name": "m1"}})";
                             } else {
                                 response.body = fmt::format(
                                     R"({{"message": "refused", "code": {}}})", response.code);
                             }
                             return response;
                         }));
    std::map<std::string, std::string> options = {
        {CatalogOptions::URI, server->GetBaseUri()},
        {CatalogOptions::TOKEN_PROVIDER, "bear"},
        {CatalogOptions::TOKEN, kToken},
        {RestApi::kOptionUrlPrefix, "p1"},
    };
    ASSERT_OK_AND_ASSIGN(std::unique_ptr<RestApi> api,
                         RestApi::Create(options, "", /*config_required=*/false));

    ASSERT_OK_AND_ASSIGN(
        AuthTableQueryResponse response,
        api->AuthTableQuery(Identifier("db1", "t1$branch_b1"), std::vector<std::string>{"id"}));
    ASSERT_EQ(std::vector<std::string>({"f1", "f2"}), response.GetFilter());
    ASSERT_EQ((std::map<std::string, std::string>{{"name", "m1"}}), response.GetColumnMasking());
    ASSERT_OK_AND_ASSIGN(AuthTableQueryResponse all_columns,
                         api->AuthTableQuery(Identifier("db1", "t1"), std::nullopt));
    ASSERT_EQ(response.GetFilter(), all_columns.GetFilter());
    {
        std::lock_guard<std::mutex> guard(mutex);
        ASSERT_EQ(2u, requests.size());
        ASSERT_EQ("POST", requests[0].method);
        ASSERT_EQ("/v1/p1/databases/db1/tables/t1$branch_b1/auth", requests[0].path);
        ASSERT_OK_AND_ASSIGN(AuthTableQueryRequest sent,
                             AuthTableQueryRequest::FromJsonString(requests[0].body));
        ASSERT_EQ(std::optional<std::vector<std::string>>(std::vector<std::string>{"id"}),
                  sent.GetSelect());
        ASSERT_EQ("/v1/p1/databases/db1/tables/t1/auth", requests[1].path);
        ASSERT_OK_AND_ASSIGN(AuthTableQueryRequest sent_all_columns,
                             AuthTableQueryRequest::FromJsonString(requests[1].body));
        ASSERT_FALSE(sent_all_columns.GetSelect());
    }

    response_code = 404;
    Status not_exist = api->AuthTableQuery(Identifier("db1", "t1"), std::nullopt).status();
    ASSERT_TRUE(not_exist.IsNotExist()) << not_exist.ToString();
    response_code = 403;
    Status forbidden = api->AuthTableQuery(Identifier("db1", "t1"), std::nullopt).status();
    ASSERT_TRUE(forbidden.IsIOError()) << forbidden.ToString();
    ASSERT_NE(nullptr, forbidden.detail());
    ASSERT_EQ(403, static_cast<const RestErrorDetail*>(forbidden.detail().get())->GetCode());
    response_code = 501;
    Status not_implemented = api->AuthTableQuery(Identifier("db1", "t1"), std::nullopt).status();
    ASSERT_TRUE(not_implemented.IsNotImplemented()) << not_implemented.ToString();
}

}  // namespace paimon::test
