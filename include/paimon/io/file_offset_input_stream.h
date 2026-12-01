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

#include <cstdint>

#include "paimon/fs/file_system.h"

namespace paimon {

/// A stream whose position zero can be at an offset in the file identified by GetUri().
/// Wrappers that preserve positions forward the backing stream's file offset.
class PAIMON_EXPORT FileOffsetInputStream : public InputStream {
 public:
    ~FileOffsetInputStream() override = default;

    /// Returns the nonnegative backing-file offset of position zero.
    virtual Result<int64_t> GetFileOffset() const = 0;

    /// Ordinary whole-file streams start at offset zero.
    static Result<int64_t> GetFileOffset(const InputStream& stream);
};

}  // namespace paimon
