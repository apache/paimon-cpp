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

#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "arrow/type_fwd.h"
#include "paimon/common/reader/data_file_reader_factory.h"
#include "paimon/core/core_options.h"
#include "paimon/core/deletionvectors/deletion_vector.h"
#include "paimon/core/io/field_mapping_reader.h"
#include "paimon/core/operation/internal_read_context.h"
#include "paimon/core/operation/split_read.h"
#include "paimon/core/schema/schema_manager.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/core/utils/file_store_path_factory.h"
#include "paimon/format/reader_builder.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/reader/file_batch_reader.h"
#include "paimon/result.h"
#include "paimon/status.h"
#include "paimon/utils/roaring_bitmap32.h"

namespace arrow {
class MemoryPool;
class Schema;
}  // namespace arrow

namespace paimon {
class BinaryRow;
class DataField;
class DataFilePathFactory;
class DataSplitImpl;
class Executor;
class FieldMappingBuilder;
class FieldMappingReader;
class FileStorePathFactory;
class InternalReadContext;
class MemoryPool;
class PreciseFileIndexRead;
class Predicate;
struct BlobReadContext;
struct DataFileMeta;
class TableSchema;

class AbstractSplitRead : public SplitRead {
 public:
    /// Supplies the complete predicate for a file. The provider must be nonempty, but may return
    /// a null predicate when no predicate applies to an individual file.
    using PredicateProvider =
        std::function<Result<std::shared_ptr<Predicate>>(const std::shared_ptr<DataFileMeta>&)>;

    ~AbstractSplitRead() override = default;

    /// `extra_format_options` are merged over the table options when building the format
    /// reader, e.g. to switch the blob format reader into placeholder-aware mode for the
    /// data-evolution blob fallback read path.
    Result<std::vector<std::unique_ptr<FileBatchReader>>> CreateRawFileReaders(
        const BinaryRow& partition, const std::vector<std::shared_ptr<DataFileMeta>>& data_files,
        const std::shared_ptr<arrow::Schema>& read_schema,
        const std::shared_ptr<Predicate>& predicate, DeletionVector::Factory dv_factory,
        const std::optional<std::vector<Range>>& row_ranges,
        const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
        const std::map<std::string, std::string>& extra_format_options) const;

 protected:
    virtual Result<std::unique_ptr<FileBatchReader>> CreatePreciseFileIndexReader(
        const BinaryRow& partition, const std::shared_ptr<DataFileMeta>& file,
        const std::shared_ptr<arrow::Schema>& read_schema,
        const std::shared_ptr<Predicate>& predicate, DeletionVector::Factory dv_factory,
        const std::optional<std::vector<Range>>& row_ranges,
        const std::shared_ptr<DataFilePathFactory>& path_factory,
        const std::map<std::string, std::string>& extra_format_options) const;

    struct RawFileReaderWithMeta {
        std::shared_ptr<DataFileMeta> file;
        std::unique_ptr<FileBatchReader> reader;
        std::shared_ptr<BlobReadContext> blob_context = nullptr;
    };

    AbstractSplitRead(const std::shared_ptr<FileStorePathFactory>& path_factory,
                      const std::shared_ptr<InternalReadContext>& context,
                      std::unique_ptr<SchemaManager>&& schema_manager,
                      const std::shared_ptr<MemoryPool>& memory_pool,
                      const std::shared_ptr<Executor>& executor);

    /// Creates raw readers using each file's predicate for pushdown or precise evaluation before
    /// root search. The provider is called once per file and may be called concurrently.
    Result<std::vector<std::unique_ptr<FileBatchReader>>> CreateRawFileReadersWithPredicateProvider(
        const BinaryRow& partition, const std::vector<std::shared_ptr<DataFileMeta>>& data_files,
        const std::shared_ptr<arrow::Schema>& read_schema, PredicateProvider predicate_provider,
        DeletionVector::Factory dv_factory, const std::optional<std::vector<Range>>& row_ranges,
        const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
        const std::map<std::string, std::string>& extra_format_options) const;

    /// Creates raw readers while preserving the metadata associated with every reader which was
    /// not eliminated by a file index or deletion vector. Set `attach_blob_context` only for
    /// data-evolution blob fallback readers.
    Result<std::vector<RawFileReaderWithMeta>> CreateRawFileReadersWithMeta(
        const BinaryRow& partition, const std::vector<std::shared_ptr<DataFileMeta>>& data_files,
        const std::shared_ptr<arrow::Schema>& read_schema,
        const std::shared_ptr<Predicate>& predicate, DeletionVector::Factory dv_factory,
        const std::optional<std::vector<Range>>& row_ranges,
        const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
        const std::map<std::string, std::string>& extra_format_options,
        bool attach_blob_context) const;

    /// Returns a null reader without opening the data file if its format lacks RowGroupFilter.
    Result<std::unique_ptr<FileBatchReader>> OpenRowGroupFilterReader(
        const std::shared_ptr<DataFileMeta>& file,
        const DataFilePathFactory& data_file_path_factory) const;

    Result<std::unique_ptr<FileBatchReader>> ConfigureOpenedFileReader(
        const BinaryRow& partition, const std::shared_ptr<DataFileMeta>& file,
        const std::shared_ptr<arrow::Schema>& read_schema, DeletionVector::Factory dv_factory,
        const std::optional<std::vector<Range>>& row_ranges,
        const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
        std::unique_ptr<FileBatchReader> file_reader) const;

    Result<std::shared_ptr<Predicate>> CreatePushDownPredicate(
        const std::shared_ptr<Predicate>& predicate) const;

    Result<std::unique_ptr<BatchReader>> ApplyPredicateFilterIfNeeded(
        std::unique_ptr<BatchReader>&& reader, const std::shared_ptr<Predicate>& predicate) const;

 protected:
    /// Applies file-index and deletion-vector filtering to `file_reader`, returning nullptr if
    /// the file is completely skipped.
    ///
    /// @param data_schema Full logical schema of the data file; may be `nullptr` when file-index
    ///                    evaluation is skipped (e.g., when there is no predicate, file-index read
    ///                    is disabled, or `!HasFileIndex(file)`). Overrides must guard
    ///                    `data_schema != nullptr` before using it.
    virtual Result<std::unique_ptr<FileBatchReader>> ApplyIndexAndDvReaderIfNeeded(
        std::unique_ptr<FileBatchReader>&& file_reader, const std::shared_ptr<DataFileMeta>& file,
        const std::shared_ptr<arrow::Schema>& data_schema,
        const std::shared_ptr<arrow::Schema>& read_schema,
        const std::shared_ptr<Predicate>& predicate, DeletionVector::Factory dv_factory,
        const std::optional<std::vector<Range>>& row_ranges,
        const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
        const std::map<std::string, std::string>& file_index_options) const;

    static Result<std::unique_ptr<FileBatchReader>> ApplyBitmapSelection(
        std::unique_ptr<FileBatchReader>&& file_reader,
        const std::shared_ptr<arrow::Schema>& read_schema,
        const std::shared_ptr<Predicate>& predicate, std::optional<RoaringBitmap32> selection);

    /// Returns true if `file_meta` carries an embedded file index or a `.index` sidecar file.
    static bool HasFileIndex(const std::shared_ptr<DataFileMeta>& file_meta);

    // 1. project write cols to data schema
    // 2. add partition fields (if write cols not contain)
    // 3. add row tracking fields
    static Result<std::vector<DataField>> ProjectFieldsForRowTrackingAndDataEvolution(
        const std::shared_ptr<TableSchema>& data_schema,
        const std::optional<std::vector<std::string>>& write_cols);

 private:
    friend class PreciseFileIndexRead;

    Result<std::vector<RawFileReaderWithMeta>> CreateRawFileReadersWithMetaImpl(
        const BinaryRow& partition, const std::vector<std::shared_ptr<DataFileMeta>>& data_files,
        const std::shared_ptr<arrow::Schema>& read_schema, PredicateProvider predicate_provider,
        DeletionVector::Factory dv_factory, const std::optional<std::vector<Range>>& row_ranges,
        const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
        const std::map<std::string, std::string>& extra_format_options,
        bool attach_blob_context) const;

    /// What a data file is opened with, gathered from the context and the table options once so
    /// that the reader builder and the file reader cannot be built from different answers.
    DataFileReadOptions BuildDataFileReadOptions() const;

    // Return metadata with a null reader if the data file is skipped by index or dv.
    Result<RawFileReaderWithMeta> CreateRawFileReader(
        const BinaryRow& partition, const std::shared_ptr<DataFileMeta>& file,
        const FieldMappingBuilder* field_mapping_builder, DeletionVector::Factory dv_factory,
        const std::optional<std::vector<Range>>& row_ranges,
        const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
        const std::map<std::string, std::string>& extra_format_options,
        bool attach_blob_context) const;

    Result<std::unique_ptr<ReaderBuilder>> PrepareReaderBuilder(
        const std::string& format_identifier,
        const std::map<std::string, std::string>& extra_format_options) const;

    Result<std::unique_ptr<FileBatchReader>> CreateFileBatchReader(
        const std::string& file_format_identifier, const std::string& data_file_path,
        int64_t data_file_size, std::unique_ptr<ReaderBuilder> reader_builder) const;

    // A merged read can reuse the reader opened for row-group statistics.
    using ReaderSource =
        std::variant<std::unique_ptr<ReaderBuilder>, std::unique_ptr<FileBatchReader>>;

    // return nullptr if data file is skipped by index or dv
    Result<std::unique_ptr<FieldMappingReader>> CreateFieldMappingReader(
        ReaderSource source, const std::shared_ptr<DataFileMeta>& file_meta,
        const BinaryRow& partition, const FieldMappingBuilder* field_mapping_builder,
        DeletionVector::Factory dv_factory, const std::optional<std::vector<Range>>& row_ranges,
        const std::shared_ptr<DataFilePathFactory>& data_file_path_factory,
        const RoaringBitmap32* exact_selection,
        std::shared_ptr<BlobReadContext> blob_context) const;

    /// The returned field ID set contains MAP fields handled by shredding read plans. It tells
    /// FieldMappingReader to skip its generic selected-key filtering because the plans have already
    /// applied any requested key selection.
    Result<std::pair<std::unique_ptr<FileBatchReader>, std::set<int32_t>>>
    ApplyShreddingReaderIfNeeded(std::unique_ptr<FileBatchReader>&& file_reader,
                                 const std::shared_ptr<arrow::Schema>& read_schema) const;

    static bool NeedCompleteRowTrackingFields(bool row_tracking_enabled,
                                              const std::shared_ptr<arrow::Schema>& read_schema);

 protected:
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<arrow::MemoryPool> arrow_pool_;
    std::shared_ptr<Executor> executor_;
    std::shared_ptr<FileStorePathFactory> path_factory_;
    CoreOptions options_;
    // user recall schema
    std::shared_ptr<arrow::Schema> raw_read_schema_;
    std::shared_ptr<InternalReadContext> context_;
    std::unique_ptr<SchemaManager> schema_manager_;
};

}  // namespace paimon
