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
#include <optional>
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
    /// Before merging each key, retain all level-0 records and only the first record
    /// at the smallest positive file level, if any. FileMeta().level supplies the level.
    bool UseLookupMerge() const;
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
    /// Check each file's format and planned read schema.
    /// Rejecting one file sends the complete split to TableRead.
    virtual bool SupportsFile(const FileReadDescriptor& /*file*/) const {
        return true;
    }

    // TODO(xinyu.lxy): Expose the field-level merge rules and delete options in MergeSpec.
    /// Opt in only when the complete merge can be executed. Defaults to false.
    /// Return false for AGGREGATE and PARTIAL_UPDATE to fall back to TABLE_READ
    /// until MergeSpec describes their full merge semantics.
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

    ~SplitReadDescriptor();
    SplitReadDescriptor(SplitReadDescriptor&&) noexcept;
    SplitReadDescriptor& operator=(SplitReadDescriptor&&) noexcept;

    ReadType GetReadType() const;
    /// The logical read schema may include unprojected columns needed for
    /// predicate evaluation or merging.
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

    Type type;
    /// Present only for INCLUDE and EXCLUDE. Positions are zero-based
    /// row indices in the original data file.
    std::optional<RoaringBitmap64> bitmap;
};

class PAIMON_EXPORT FileReadDescriptor final {
 public:
    ~FileReadDescriptor();
    FileReadDescriptor(FileReadDescriptor&&) noexcept;
    FileReadDescriptor& operator=(FileReadDescriptor&&) noexcept;

    const SimpleDataFileMeta& FileMeta() const;
    const std::string& FileFormat() const;
    /// Returns the full schema used for predicate pushdown, derived from the writer schema
    /// without opening the file. For primary-key tables it includes _SEQUENCE_NUMBER and
    /// _VALUE_KIND before the table columns.
    /// Dynamic write options such as MAP shared shredding can change the physical layout.
    /// External readers should verify the layout when opening each file. If any layout is
    /// unsupported, fall back to TableRead for the entire split before emitting any rows.
    Result<std::unique_ptr<::ArrowSchema>> GetFileSchema() const;
    /// Returns the projected columns the external reader should materialize.
    Result<std::unique_ptr<::ArrowSchema>> GetFileReadSchema() const;
    /// FieldMapping()[i] gives the source of column i in SplitReadDescriptor::GetReadSchema().
    const std::vector<FieldReadInfo>& FieldMapping() const;
    /// Optional pruning predicate. LeafPredicate::FieldIndex() is the zero-based column
    /// index in GetFileSchema(). Predicate columns may be absent from GetFileReadSchema().
    /// The stable Paimon field ID is in the column's paimon.id metadata.
    /// Apply the full residual after visibility and merging.
    const Predicate* GetPushDownPredicate() const;
    /// Evaluates the file index and deletion vector on demand.
    /// File indexes can prune on columns outside GetFileReadSchema().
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

/// Reuses table metadata and projections across splits of a single batch read.
class PAIMON_EXPORT SplitReadDescriptorBuilder final {
 public:
    /// Consumes the request. Rebuild an equivalent ReadContext for a TableRead fallback.
    static Result<std::unique_ptr<SplitReadDescriptorBuilder>> Create(
        std::unique_ptr<ReadContext> read_context);
    ~SplitReadDescriptorBuilder();

    /// Describe a scanned or deserialized split from this read. Build() may be called
    /// concurrently on the same builder. In that case, the file systems and memory
    /// pool used by the builder, including those supplied through ReadContext, must
    /// be thread-safe. A capabilities instance shared across calls must also be
    /// thread-safe. Capabilities are borrowed only for this call.
    /// Returned descriptors can outlive both the builder and the split.
    Result<SplitReadDescriptor> Build(const std::shared_ptr<Split>& split,
                                      const FileReaderCapabilities& capabilities) const;

 private:
    struct Impl;
    explicit SplitReadDescriptorBuilder(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};
}  // namespace paimon
