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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#pragma once

#include <memory>

#include "paimon/cache/cache.h"
#include "paimon/reader/file_batch_reader.h"

namespace paimon::vortex {

struct PAIMON_EXPORT ReaderCacheEntry {
    std::shared_ptr<CacheKey> key;
    std::shared_ptr<CacheValue> value;
};

/// Export an open Vortex reader's file source for an external Cache::Put.
/// The input URI must identify an immutable file. The entry retains the source and its
/// input stream after the reader closes. Each cache hit creates an independent scan.
/// The cache weight includes Vortex's footer size estimate and the C++ source object.
PAIMON_EXPORT Result<ReaderCacheEntry> GetReaderCacheEntry(const FileBatchReader& reader);

}  // namespace paimon::vortex
