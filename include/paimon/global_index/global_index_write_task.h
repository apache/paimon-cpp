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
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "paimon/commit_message.h"
#include "paimon/global_index/indexed_split.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/result.h"
#include "paimon/status.h"
#include "paimon/utils/range.h"
#include "paimon/visibility.h"

struct ArrowArray;
struct ArrowSchema;

namespace paimon {
/// Writes a range-level global index for a specific data split and field.
class PAIMON_EXPORT GlobalIndexWriteTask {
 public:
    GlobalIndexWriteTask() = delete;
    ~GlobalIndexWriteTask() = delete;

    /// Identifies a single Java centroid build group. All its shards share the same range and
    /// source.
    struct PAIMON_EXPORT VectorShardWriteContext {
        std::string table_path;
        std::map<std::string, std::string> partition;
        /// Inclusive source range for this build. Its first row maps to file-local row ID zero.
        Range source_row_range;
        std::string field_name;
        std::vector<std::string> extra_field_names;  // Reserved. Currently must be empty.
        std::string index_type;
        std::string source_meta;  // Serialized Java DataEvolutionIndexSourceMeta.

        /// Unique build group ID, reused on retry. Enable checkpoints only if Spark can replay
        /// every (global row ID, vector) pair in the same order for each centroid. Otherwise
        /// leave this unset and disable indexer checkpoints. Concurrent attempts of the same
        /// shard must use separate IDs.
        std::optional<std::string> checkpoint_task_id;
        /// Inclusive row ID range recorded in the manifest for the whole index group.
        /// Leave unset to use source_row_range. For example, when appending rows
        /// [1100, 1149] to an index covering [1000, 1099], set source_row_range to [1100, 1149]
        /// and row_range to [1000, 1149]. The new shard's row_id_offset is 1100 - 1000 = 100.
        std::optional<Range> row_range = std::nullopt;
    };

    class PAIMON_EXPORT VectorIndexWriter {
     public:
        virtual ~VectorIndexWriter() = default;

        /// Consumes an Arrow struct array matching the input schema. Each _ROW_ID must be a
        /// non-null global row ID in context.source_row_range. The writer converts it to a
        /// shard-local ID. Buffers may be retained until Finish(). A failed batch closes the
        /// writer.
        virtual Status AddBatch(::ArrowArray* batch) = 0;

        /// Closes the writer and returns the index increment for the Spark driver.
        virtual Result<std::shared_ptr<CommitMessage>> Finish() = 0;
    };

    /// Create the writer when the first non-null vector for this centroid arrives after shuffle.
    /// An empty centroid has no shard file or shard commit message. Calling Finish() on a writer
    /// with no indexed vectors returns an error.
    /// Consumes arrow_schema on writer creation. The struct must include the vector column
    /// named by context.field_name and an int64 _ROW_ID column, in either order.
    /// A custom pool must outlive the writer and its returned commit message.
    /// Pass nullptr to use the default pool or filesystem.
    static Result<std::unique_ptr<VectorIndexWriter>> CreateVectorIndexWriter(
        const VectorShardWriteContext& context, int32_t centroid_id, ::ArrowSchema* arrow_schema,
        const std::map<std::string, std::string>& options, const std::shared_ptr<MemoryPool>& pool,
        const std::shared_ptr<FileSystem>& file_system);

    /// Builds and writes a global index for the specified data range.
    ///
    /// @param table_path   Path to the table root directory where index files are stored.
    /// @param field_name   Name of the indexed column (must be present in the table schema).
    /// @param index_type   Type of global index to build (e.g., "btree", "lumina").
    /// @param indexed_split The indexed split containing the actual data (e.g., Parquet file) and
    ///                      row id range [from, to] for data to build index.
    ///                     The range must be fully contained within the data covered
    ///                     by the given `indexed_split`.
    /// @param options      Index-specific configuration (e.g., false positive rate for bloom
    ///                     filters).
    /// @param task_id      When checkpoints are enabled, the caller must provide a non-empty task
    ///                     identifier that uniquely identifies an index build task within the
    ///                     global index directory, including tables sharing an external path.
    ///                     Reuse it when retrying the same build. If the source data, build
    ///                     configuration, or build source code changes, use a new identifier;
    ///                     otherwise, the index build may fail. Pass nullopt when checkpoints are
    ///                     disabled. Index types without checkpoint support ignore this value.
    /// @param pool         Memory pool for index construction. A custom pool must outlive the
    ///                     returned commit message. Pass `nullptr` to use the default pool.
    /// @param file_system  Specifies the file system for file operations.
    ///                     If `nullptr`, use default file system.
    /// @return A `Result` containing a shared pointer to the `CommitMessage` with index metadata,
    ///         or an error if indexing fails (e.g., unsupported type, I/O error).
    static Result<std::shared_ptr<CommitMessage>> WriteIndex(
        const std::string& table_path, const std::string& field_name, const std::string& index_type,
        const std::shared_ptr<IndexedSplit>& indexed_split,
        const std::map<std::string, std::string>& options,
        const std::optional<std::string>& task_id, const std::shared_ptr<MemoryPool>& pool,
        const std::shared_ptr<FileSystem>& file_system = nullptr);

    /// Deletes all checkpoints left by a global index build task. The caller must ensure that this
    /// task is no longer building or being retried.
    ///
    /// @param table_path   Path to the table root directory used for the build.
    /// @param task_id      Task ID passed to `WriteIndex` or the centroid group's
    ///                     checkpoint_task_id.
    /// @param options      Configuration overrides. Used to load the schema, then merged with
    ///                     schema options, with these overrides taking precedence. Checkpoints
    ///                     are deleted from the configured global index external path, or from
    ///                     the table's index directory when no external path is configured.
    /// @param file_system  Specifies the file system. If `nullptr`, use default file system.
    /// @return OK if the task directory was deleted or does not exist.
    ///         File system errors are propagated to the caller without being suppressed.
    static Status DeleteCheckpoint(const std::string& table_path, const std::string& task_id,
                                   const std::map<std::string, std::string>& options,
                                   const std::shared_ptr<FileSystem>& file_system = nullptr);
};

}  // namespace paimon
