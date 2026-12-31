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

#include "paimon/table/source/split_read_descriptor.h"

#include <optional>
#include <utility>

#include "arrow/c/abi.h"
#include "arrow/c/bridge.h"
#include "arrow/type.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/core/deletionvectors/bitmap_deletion_vector.h"
#include "paimon/core/deletionvectors/deletion_vector.h"
#include "paimon/core/io/file_index_evaluator.h"
#include "paimon/core/table/source/split_read_descriptor_impl.h"
#include "paimon/file_index/file_index_result.h"
#include "paimon/status.h"
#include "paimon/utils/roaring_bitmap32.h"

namespace paimon {
namespace {
Result<std::unique_ptr<::ArrowSchema>> ExportReadSchema(const arrow::Schema& schema) {
    auto out = std::make_unique<::ArrowSchema>();
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(schema, out.get()));
    return out;
}

Result<RoaringBitmap64> ReadDeletedRows(const FileSystem* fs, const DeletionFile& deletion,
                                        int64_t row_count, MemoryPool* pool) {
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<DeletionVector> dv,
                           DeletionVector::Read(fs, deletion, pool));
    PAIMON_ASSIGN_OR_RAISE(int64_t count, dv->GetCardinality());
    if (count < 0 || count > row_count ||
        (deletion.cardinality && *deletion.cardinality != count)) {
        return Status::Invalid("Deletion vector cardinality mismatch: ", deletion.path);
    }
    RoaringBitmap64 rows;
    if (const auto* bitmap = dynamic_cast<const BitmapDeletionVector*>(dv.get())) {
        rows = *bitmap->GetBitmap();
    } else {
        // TODO(xinyu.lxy): Benchmark converting DV64 by bitmap container for dense deletions.
        PAIMON_RETURN_NOT_OK(dv->ForEachDeletedPosition([&](int64_t pos) {
            if (pos >= 0 && pos < row_count) {
                rows.Add(pos);
            }
        }));
    }
    if (rows.Cardinality() != count || rows.EqualOrLarger(row_count) != rows.End()) {
        return Status::Invalid("Invalid deletion vector positions: ", deletion.path);
    }
    return rows;
}
}  // namespace

SplitReadDescriptor::SplitReadDescriptor(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
SplitReadDescriptor::~SplitReadDescriptor() = default;
SplitReadDescriptor::SplitReadDescriptor(SplitReadDescriptor&&) noexcept = default;
SplitReadDescriptor& SplitReadDescriptor::operator=(SplitReadDescriptor&&) noexcept = default;

FileReadDescriptor::FileReadDescriptor(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
FileReadDescriptor::~FileReadDescriptor() = default;
FileReadDescriptor::FileReadDescriptor(FileReadDescriptor&&) noexcept = default;
FileReadDescriptor& FileReadDescriptor::operator=(FileReadDescriptor&&) noexcept = default;

MergeSpec::MergeSpec(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
MergeSpec::~MergeSpec() = default;
MergeSpec::MergeSpec(MergeSpec&&) noexcept = default;
MergeSpec& MergeSpec::operator=(MergeSpec&&) noexcept = default;

SplitReadDescriptor::ReadType SplitReadDescriptor::GetReadType() const {
    return impl_->read_type;
}

Result<std::unique_ptr<::ArrowSchema>> SplitReadDescriptor::GetReadSchema() const {
    if (!impl_->read_schema) {
        return Status::NotImplemented("This split requires TableRead");
    }
    return ExportReadSchema(*impl_->read_schema);
}

const std::vector<PartitionValue>& SplitReadDescriptor::Partition() const {
    return impl_->partition;
}

const std::vector<FileReadDescriptor>& SplitReadDescriptor::Files() const {
    return impl_->files;
}

const MergeReadInfo* SplitReadDescriptor::GetMergeReadInfo() const {
    return impl_->merge_read_info.get();
}

MergeEngine MergeSpec::GetMergeEngine() const {
    return impl_->merge_engine;
}

Result<std::unique_ptr<::ArrowSchema>> MergeSpec::GetPrimaryKeySchema() const {
    return ExportReadSchema(*impl_->primary_key_schema);
}

Result<std::unique_ptr<::ArrowSchema>> MergeSpec::GetSequenceFieldSchema() const {
    return ExportReadSchema(*impl_->sequence_field_schema);
}

SortOrder MergeSpec::GetSequenceFieldSortOrder() const {
    return impl_->sequence_field_sort_order;
}

bool MergeSpec::IgnoreDelete() const {
    return impl_->ignore_delete;
}

bool MergeSpec::UseLookupMerge() const {
    return impl_->use_lookup_merge;
}

bool MergeSpec::HasDeletionVector() const {
    return impl_->has_deletion_vector;
}

const SimpleDataFileMeta& FileReadDescriptor::FileMeta() const {
    return impl_->meta;
}

const std::string& FileReadDescriptor::FileFormat() const {
    return impl_->file_format;
}

Result<std::unique_ptr<::ArrowSchema>> FileReadDescriptor::GetFileSchema() const {
    return ExportReadSchema(*impl_->file_schema);
}

Result<std::unique_ptr<::ArrowSchema>> FileReadDescriptor::GetFileReadSchema() const {
    return ExportReadSchema(*impl_->file_read_schema);
}

const std::vector<FieldReadInfo>& FileReadDescriptor::FieldMapping() const {
    return impl_->field_mapping;
}

const Predicate* FileReadDescriptor::GetPushDownPredicate() const {
    return impl_->push_down_predicate.get();
}

Result<RowSelection> FileReadDescriptor::ReadRowSelection() const {
    using Type = RowSelection::Type;
    const auto& file = *impl_;
    if (!file.deletion_file && !file.file_index_predicate) {
        return RowSelection{file.meta.row_count == 0 ? Type::NONE : Type::ALL, std::nullopt};
    }
    std::optional<RoaringBitmap64> deleted;
    if (file.deletion_file) {
        PAIMON_ASSIGN_OR_RAISE(deleted, ReadDeletedRows(file.fs.get(), *file.deletion_file,
                                                        file.meta.row_count, file.pool.get()));
    }

    if (file.file_index_predicate) {
        PAIMON_ASSIGN_OR_RAISE(
            std::unique_ptr<FileIndexEvaluator> evaluator,
            FileIndexEvaluator::Create(file.file_schema, *file.file_index_options,
                                       file.data_file_path_factory, file.data_file, file.fs,
                                       /*cache=*/nullptr, file.pool));
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileIndexResult> result,
                               evaluator->Evaluate(file.file_index_predicate));
        PAIMON_ASSIGN_OR_RAISE(bool remain, result->IsRemain());
        if (!remain) {
            return RowSelection{Type::NONE, std::nullopt};
        }
        if (auto* bitmap = dynamic_cast<BitmapIndexResult*>(result.get())) {
            PAIMON_ASSIGN_OR_RAISE(const RoaringBitmap32* positions, bitmap->GetBitmap());
            RoaringBitmap64 candidates(*positions);
            if (candidates.EqualOrLarger(file.meta.row_count) != candidates.End()) {
                return Status::Invalid("File index position out of bounds: ", file.meta.file_path);
            }
            if (deleted) {
                candidates -= *deleted;
            }
            if (candidates.IsEmpty()) {
                return RowSelection{Type::NONE, std::nullopt};
            }
            return RowSelection{Type::INCLUDE, std::move(candidates)};
        }
    }
    // Preserve a sparse mask rather than materializing the complement of a large file.
    if (file.meta.row_count == 0 || (deleted && deleted->Cardinality() == file.meta.row_count)) {
        return RowSelection{Type::NONE, std::nullopt};
    }
    if (!deleted || deleted->IsEmpty()) {
        return RowSelection{Type::ALL, std::nullopt};
    }
    return RowSelection{Type::EXCLUDE, std::move(deleted)};
}
}  // namespace paimon
