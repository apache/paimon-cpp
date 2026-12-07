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

#include <memory>
#include <utility>

#include "paimon/read_context.h"

#ifdef ARROW_C_DATA_INTERFACE
#error "ReadContext must leave Arrow C Data definitions to the consumer"
#endif

#include "arrow/c/abi.h"

#ifndef ARROW_STATISTICS_KEY_NULL_COUNT_EXACT
#error "The consumer must see Arrow's C Data statistics definitions"
#endif

bool CheckArrowSchemaExchange() {
    bool released = false;
    {
        auto schema = std::make_unique<ArrowSchema>();
        schema->format = "+s";
        schema->private_data = &released;
        schema->release = [](ArrowSchema* c_schema) {
            *static_cast<bool*>(c_schema->private_data) = true;
            c_schema->release = nullptr;
        };
        paimon::ReadContextBuilder builder("install-smoke-table");
        auto context = builder.SetReadSchema(std::move(schema)).Finish();
        if (!context.ok() || !context.value()->HasReadSchema()) {
            return false;
        }
    }
    return released;
}
