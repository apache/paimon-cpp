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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "paimon/options/merge_engine.h"
#include "paimon/options/sort_order.h"
#include "paimon/predicate/literal.h"
#include "paimon/read_context.h"
#include "paimon/result.h"
#include "paimon/simple_data_file_meta.h"
#include "paimon/table/source/split.h"
#include "paimon/utils/roaring_bitmap64.h"
#include "paimon/visibility.h"

struct ArrowSchema;

namespace paimon {
class FileReadDescriptor;
class Predicate;
struct MergeReadInfo;

/// Logical comparison fields in comparison order. Schema getters export independent
/// Arrow C schemas. Import each result or call its release callback before destruction.
class PAIMON_EXPORT MergeSpec final {
 public:
    ~MergeSpec();
    MergeSpec(MergeSpec&&) noexcept;
    MergeSpec& operator=(MergeSpec&&) noexcept;

    MergeEngine GetMergeEngine() const;
    Result<std::unique_ptr<::ArrowSchema>> GetPrimaryKeySchema() const;
    /// A zero-column schema selects the system sequence number.
    Result<std::unique_ptr<::ArrowSchema>> GetSequenceFieldSchema() const;
    SortOrder GetSequenceFieldSortOrder() const;
    bool IgnoreDelete() const;
    bool HasDeletionVector() const;

 private:
    friend class SplitReadDescriptorBuilder;
    struct Impl;
    explicit MergeSpec(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

class PAIMON_EXPORT FileReaderCapabilities {
 public:
    virtual ~FileReaderCapabilities() = default;
    /// Check each file's format and physical schema.
    /// Rejecting one file sends the complete split to TableRead.
    virtual bool SupportsFile(const FileReadDescriptor& /*file*/) const {
        return true;
    }

    /// Opt in only when the complete merge can be executed. Defaults to false.
    virtual bool SupportsMerge(const MergeSpec& /*merge_spec*/) const {
        return false;
    }
};

struct PAIMON_EXPORT PartitionValue {
    /// Stable Paimon field ID of the partition column.
    int32_t field_id;
    Literal value;
};

/// Describes one batch split. File indexes and deletion vectors are evaluated lazily
/// by FileReadDescriptor::ReadRowSelection().
class PAIMON_EXPORT SplitReadDescriptor final {
 public:
    /// TABLE_READ exposes no files. MERGE_FILE requires merging complete sections.
    enum class ReadType { TABLE_READ, RAW_FILE, MERGE_FILE };

    /// Accepts a scanned or deserialized split and consumes its matching read context.
    /// Keep the split and rebuild the same context for a TableRead fallback.
    static Result<SplitReadDescriptor> Create(const std::shared_ptr<Split>& split,
                                              std::unique_ptr<ReadContext> read_context,
                                              const FileReaderCapabilities& capabilities);

    ~SplitReadDescriptor();
    SplitReadDescriptor(SplitReadDescriptor&&) noexcept;
    SplitReadDescriptor& operator=(SplitReadDescriptor&&) noexcept;

    ReadType GetReadType() const;
    /// Logical columns in FieldMapping() order. MERGE_FILE appends missing primary key,
    /// sequence and system columns after the requested columns.
    /// Returns NotImplemented for TABLE_READ.
    Result<std::unique_ptr<::ArrowSchema>> GetReadSchema() const;
    const std::vector<PartitionValue>& Partition() const;
    const std::vector<FileReadDescriptor>& Files() const;
    const MergeReadInfo* GetMergeReadInfo() const;

 private:
    friend class SplitReadDescriptorBuilder;
    struct Impl;
    explicit SplitReadDescriptor(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

struct PAIMON_EXPORT FieldReadInfo {
    enum class Source { FILE, PARTITION, NULL_VALUE };

    Source source;
    /// Zero-based index into FileReadDescriptor::GetFileReadSchema() for FILE or
    /// SplitReadDescriptor::Partition() for PARTITION. Set to -1 for NULL_VALUE.
    int32_t source_index;
};

struct PAIMON_EXPORT RowSelection {
    enum class Type { ALL, NONE, INCLUDE, EXCLUDE };

    /// Original zero-based file positions, before any Parquet pruning.
    /// ALL and NONE carry an empty bitmap.
    Type type;
    RoaringBitmap64 bitmap;
};

class PAIMON_EXPORT FileReadDescriptor final {
 public:
    ~FileReadDescriptor();
    FileReadDescriptor(FileReadDescriptor&&) noexcept;
    FileReadDescriptor& operator=(FileReadDescriptor&&) noexcept;

    const SimpleDataFileMeta& FileMeta() const;
    const std::string& FileFormat() const;
    Result<std::unique_ptr<::ArrowSchema>> GetFileReadSchema() const;
    /// FieldMapping()[i] gives the source of column i in SplitReadDescriptor::GetReadSchema().
    const std::vector<FieldReadInfo>& FieldMapping() const;
    /// Optional pruning predicate. LeafPredicate::FieldIndex() is the zero-based column
    /// index in GetFileReadSchema(). The stable Paimon field ID is in the column's
    /// paimon.id metadata. Apply the full residual after visibility and merging.
    const Predicate* GetPushDownPredicate() const;
    /// Evaluates the file index and deletion vector on demand.
    /// May perform synchronous I/O to read an external file index or a deletion vector.
    Result<RowSelection> ReadRowSelection() const;

 private:
    friend class SplitReadDescriptorBuilder;
    struct Impl;
    explicit FileReadDescriptor(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

struct PAIMON_EXPORT SortedRunInfo {
    /// Zero-based indices into SplitReadDescriptor::Files(), in concatenation order.
    std::vector<std::size_t> file_indices;
};

struct PAIMON_EXPORT Section {
    /// Merge these runs together. Distinct sections have disjoint key ranges.
    std::vector<SortedRunInfo> sorted_runs;
};

struct PAIMON_EXPORT MergeReadInfo {
    MergeSpec merge_spec;
    std::vector<Section> sections;
};
}  // namespace paimon
