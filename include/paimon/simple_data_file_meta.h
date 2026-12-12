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
#include <optional>
#include <string>

#include "paimon/data/timestamp.h"
#include "paimon/visibility.h"

namespace paimon {

/// Data file metadata shared by commit messages and splits.
struct PAIMON_EXPORT SimpleDataFileMeta {
    SimpleDataFileMeta(const std::string& _file_path, const std::string& _file_name,
                       int64_t _file_size, int64_t _row_count, int64_t _min_sequence_number,
                       int64_t _max_sequence_number, int64_t _schema_id, int32_t _level,
                       const Timestamp& _creation_time,
                       const std::optional<int64_t>& _delete_row_count)
        : file_path(_file_path),
          file_name(_file_name),
          file_size(_file_size),
          row_count(_row_count),
          min_sequence_number(_min_sequence_number),
          max_sequence_number(_max_sequence_number),
          schema_id(_schema_id),
          level(_level),
          creation_time(_creation_time),
          delete_row_count(_delete_row_count) {}

    /// Path to the data file, including the partition and bucket directories for managed files.
    /// External files retain their storage paths in both commit messages and splits.
    std::string file_path;
    std::string file_name;
    int64_t file_size;
    int64_t row_count;
    int64_t min_sequence_number;
    int64_t max_sequence_number;
    int64_t schema_id;
    int32_t level;
    Timestamp creation_time;
    std::optional<int64_t> delete_row_count;

    bool operator==(const SimpleDataFileMeta& other) const;

    std::string ToString() const;
};

}  // namespace paimon
