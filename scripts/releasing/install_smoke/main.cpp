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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "paimon/api.h"
#include "paimon/data/shredding/map_shared_shredding_schema_utils.h"
#include "paimon/schema/schema.h"
#include "paimon/utils/special_field_ids.h"

#ifdef ARROW_C_DATA_INTERFACE
#error "Paimon API headers must leave the choice of Arrow C Data definitions to the consumer"
#endif

static_assert(__cplusplus == 201703L, "The installed public API must compile as C++17");

bool CheckArrowSchemaExchange();

namespace {
class EmptyPlan final : public paimon::Plan {
 public:
    const std::vector<std::shared_ptr<paimon::Split>>& Splits() const override {
        return splits_;
    }
    std::optional<int64_t> SnapshotId() const override {
        return std::nullopt;
    }

 private:
    std::vector<std::shared_ptr<paimon::Split>> splits_;
};
}  // namespace

int main() {
    const paimon::Status status = paimon::Status::Invalid("install smoke test");
    const int32_t* row_id = &paimon::SpecialFieldIds::ROW_ID;
    const bool valid_status =
        !status.ok() && status.ToString().find("install smoke test") != std::string::npos;
    const bool valid_row_id = *row_id == std::numeric_limits<int32_t>::max() - 5;

    paimon::ReadContextBuilder builder("install-smoke-table");
    auto context = builder.Finish();
    const bool valid_context = context.ok() && !context.value()->HasReadSchema();
    if (!valid_context) {
        return 1;
    }
    const auto scan = paimon::TableScan::CreateForExternalRead(nullptr);
    const auto split = paimon::SplitReadDescriptor::Describe(EmptyPlan(), 0, *context.value());
    return valid_status && valid_row_id && scan.status().IsInvalid() &&
                   split.status().IsIndexError() && CheckArrowSchemaExchange()
               ? 0
               : 1;
}
