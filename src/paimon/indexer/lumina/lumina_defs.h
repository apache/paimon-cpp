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

namespace paimon::lumina {

class LuminaDefines {
 public:
    LuminaDefines() = delete;
    ~LuminaDefines() = delete;
    static constexpr char kOptionKeyPrefix[] = "lumina.";
    static constexpr char kIdentifier[] = "lumina";

    /// Write Options
    /// When enabled, the file index writer copies non-null vectors so it can release its
    /// reference to the entire input StructArray, including non-indexed columns, after
    /// AddBatch() returns. Defaults to false.
    static constexpr char kCopyVectors[] = "copy-vectors";
};

}  // namespace paimon::lumina
