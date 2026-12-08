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

#pragma once

#include "paimon/result.h"
#include "paimon/visibility.h"

namespace paimon {

class BlobDescriptor;

/// Receives descriptors for blobs written by one table writer.
class PAIMON_EXPORT BlobConsumer {
 public:
    virtual ~BlobConsumer() = default;

    /// Accepts a descriptor for one newly written blob.
    ///
    /// `descriptor` is borrowed for this call only. A consumer that retains it must copy its fields
    /// or serialize it before returning.
    ///
    /// @param descriptor Physical path, byte offset and length of the blob payload.
    /// @return True to flush the blob output after the containing record is complete.
    virtual Result<bool> Accept(const BlobDescriptor& descriptor) = 0;
};

}  // namespace paimon
