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

#include "paimon/simple_data_file_meta.h"

#include "fmt/format.h"

namespace paimon {

bool SimpleDataFileMeta::operator==(const SimpleDataFileMeta& other) const {
    if (this == &other) {
        return true;
    }
    return file_path == other.file_path && file_name == other.file_name &&
           file_size == other.file_size && row_count == other.row_count &&
           min_sequence_number == other.min_sequence_number &&
           max_sequence_number == other.max_sequence_number && schema_id == other.schema_id &&
           level == other.level && creation_time == other.creation_time &&
           delete_row_count == other.delete_row_count;
}

std::string SimpleDataFileMeta::ToString() const {
    return fmt::format(
        "{{filePath: {}, fileName: {}, fileSize: {}, rowCount: {}, minSequenceNumber: {}, "
        "maxSequenceNumber:{}, schemaId: {}, level: {}, creationTime: {}, deleteRowCount: "
        "{}}}",
        file_path, file_name, file_size, row_count, min_sequence_number, max_sequence_number,
        schema_id, level, creation_time.ToString(),
        delete_row_count == std::nullopt ? "null" : std::to_string(delete_row_count.value()));
}

}  // namespace paimon
