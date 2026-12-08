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

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "arrow/api.h"
#include "arrow/util/crc32.h"
#include "paimon/format/format_writer.h"
#include "paimon/logging.h"
#include "paimon/memory/bytes.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/result.h"
#include "paimon/status.h"

namespace arrow {
class DataType;
class LargeBinaryArray;
class ListArray;
class MapArray;
}  // namespace arrow
struct ArrowArray;

namespace paimon {
class BlobConsumer;
class BlobDescriptor;
class FileSystem;
class InputStream;
class Metrics;
class OutputStream;
}  // namespace paimon

namespace paimon::blob {

class BlobMetrics {
 public:
    /// Number of BLOB values (rows, ARRAY<BLOB> elements or MAP<..., BLOB> values) written as NULL
    /// because their referenced file did not exist.
    static inline const char WRITE_NULL_ON_MISSING_FILE_COUNT[] =
        "blob.write.null-on-missing-file.count";
    /// Number of BLOB values (rows, ARRAY<BLOB> elements or MAP<..., BLOB> values) written as NULL
    /// because their referenced data could not be reached.
    static inline const char WRITE_NULL_ON_FETCH_FAILURE_COUNT[] =
        "blob.write.null-on-fetch-failure.count";
};

// Blob format:
// https://cwiki.apache.org/confluence/display/PAIMON/PIP-35%3A+Introduce+Blob+to+store+multimodal+data
//
// The single field of a blob file is BLOB, ARRAY<BLOB> or MAP<..., BLOB>. An ARRAY<BLOB> or
// MAP<..., BLOB> entry stores the nested payload of the Paimon BLOB file spec, where a null element
// or value has length -1.
class BlobFormatWriter : public FileAwareFormatWriter {
 public:
    /// `write_null_on_missing_file` converts a descriptor whose referenced file does not exist
    /// (as reported by FileSystem::Exists) to a NULL element, and `write_null_on_fetch_failure`
    /// converts any other failure to access the referenced data; failures during the streaming
    /// copy always fail the write. The existence check runs only when
    /// `write_null_on_missing_file` is enabled; otherwise a missing file follows
    /// `write_null_on_fetch_failure` like any other failed open.
    /// See Options::BLOB_WRITE_NULL_ON_MISSING_FILE / BLOB_WRITE_NULL_ON_FETCH_FAILURE.
    ///
    /// A value exactly equal to BlobDefs::kPlaceholderSentinel, an ARRAY<BLOB> whose only element
    /// is that sentinel, or a MAP<..., BLOB> of exactly two entries with equal keys and null values
    /// (see BlobUtils::IsMapBlobPlaceholder), is persisted as a placeholder entry (bin_length -2,
    /// no data bytes) in every write, as Java persists its placeholder objects; any other value is
    /// written as usual.
    ///
    /// Any other MAP<..., BLOB> row fails the write before any of its bytes are written when its
    /// keys are not unique by their serialized bytes, as in Java's MapBlobElementSerializer, when
    /// it has a null key, which Java allows once but Arrow map keys cannot hold, or when it has a
    /// key the C++ reader rejects: a decimal key exceeding its precision or a string key that is
    /// not valid UTF-8. The key type must satisfy BlobUtils::IsSupportedMapBlobKeyType.
    static Result<std::unique_ptr<BlobFormatWriter>> Create(
        const std::shared_ptr<OutputStream>& out, const std::shared_ptr<arrow::DataType>& data_type,
        bool write_null_on_missing_file, bool write_null_on_fetch_failure,
        const std::shared_ptr<FileSystem>& fs, const std::shared_ptr<MemoryPool>& pool);
    static Result<std::unique_ptr<BlobFormatWriter>> Create(
        const std::shared_ptr<OutputStream>& out, const std::shared_ptr<arrow::DataType>& data_type,
        bool write_null_on_missing_file, bool write_null_on_fetch_failure,
        const std::shared_ptr<FileSystem>& fs, const std::shared_ptr<MemoryPool>& pool,
        const std::shared_ptr<BlobConsumer>& blob_consumer);

    void SetFile(const std::string& path) override {
        uri_ = path;
    }

    bool DeleteFileUponAbort() const override {
        return blob_consumer_ == nullptr;
    }

    Status AddBatch(ArrowArray* batch) override;

    Status Flush() override;

    Status Finish() override;

    Result<bool> ReachTargetSize(bool suggested_check, int64_t target_size) const override;

    std::shared_ptr<Metrics> GetWriterMetrics() const override {
        return metrics_;
    }

    Status AddMetadata(const std::map<std::string, std::string>& metadata) override;

 private:
    BlobFormatWriter(const std::shared_ptr<OutputStream>& out, const std::string& uri,
                     const std::shared_ptr<arrow::DataType>& data_type,
                     bool write_null_on_missing_file, bool write_null_on_fetch_failure,
                     const std::shared_ptr<FileSystem>& fs, const std::shared_ptr<MemoryPool>& pool,
                     const std::shared_ptr<BlobConsumer>& blob_consumer);

    void UpdateMetrics();

    Status WriteBlob(std::string_view blob_data);

    Status WriteArrayBlob(const arrow::ListArray& list_array);

    Status WriteMapBlob(const arrow::MapArray& map_array);

    /// Copy `count` blob values of `values` from `offset` into the current entry, returning the
    /// length of each one, or -1 for a null value. Each value is opened before any of its bytes are
    /// written, so a value converted to NULL leaves no partial data. As in Java, any other failure
    /// leaves a partial entry and fails the write.
    Result<std::vector<int64_t>> WriteBlobElements(const arrow::LargeBinaryArray& values,
                                                   int64_t offset, int32_t count);

    /// The bytes to copy for one blob value and the source to close after a successful copy.
    struct BlobCopySource {
        /// May be an OffsetInputStream view or the source file input stream.
        std::unique_ptr<InputStream> stream;
        /// The value for close_target:
        /// - `stream.get()` for raw bytes
        /// - the underlying file stream for a dynamic-length descriptor (length == -1)
        /// - `nullptr` for a fixed-length descriptor (length >= 0) which reuses the writer's cached
        /// source_.
        ///
        /// Non-owning; stream keeps this target alive, directly or through its wrapped stream.
        InputStream* close_target = nullptr;
    };

    /// Open an input stream on a blob value, which is either a serialized BlobDescriptor or the
    /// raw blob bytes. Returns a null stream when a failure to reach the referenced data is
    /// converted to a NULL value by `write_null_on_missing_file_` or
    /// `write_null_on_fetch_failure_`. `element_index` identifies an ARRAY<BLOB> element or a
    /// MAP<..., BLOB> value in logs and errors.
    Result<BlobCopySource> OpenBlobInputStream(std::string_view blob_data,
                                               std::optional<int32_t> element_index);

    /// Copy `source` into the current entry, returning the number of bytes copied. As in Java, a
    /// stream of the value's own is then closed, and a failure to copy or close fails the write.
    Result<int64_t> WriteBlobData(const BlobCopySource& source,
                                  std::optional<int32_t> element_index);

    /// Copy all `in->Length()` bytes of `in` into the current entry, returning the number of bytes
    /// copied. A read that returns fewer bytes than requested, e.g. because the data ends early,
    /// fails the copy.
    Result<int64_t> CopyBlobData(InputStream* in);

    Result<int64_t> BeginEntry();

    Status FinishEntry(int64_t entry_pos);

    /// Deserialize the descriptor and open an input stream on the referenced data.
    /// Returns a null stream when the failure is converted to a NULL element by
    /// `write_null_on_missing_file_` or `write_null_on_fetch_failure_`. For a descriptor with a
    /// known length, the source stream of the referenced file is kept open and reused by the next
    /// such descriptor that references the same file, which then skips the open and the existence
    /// check. A descriptor with a dynamic length (-1) always opens a stream of its own.
    Result<BlobCopySource> OpenDescriptorInputStream(std::string_view blob_data,
                                                     std::optional<int32_t> element_index);

    /// Open the file a descriptor with a known length references as the new source stream and
    /// return a view of the descriptor's range on it. No source is kept when this fails.
    Result<BlobCopySource> OpenSource(const BlobDescriptor& descriptor);

    /// Return a view of the range of a descriptor with a known length on the source stream,
    /// positioned at its start. The view shares the source stream, so it must not be closed.
    Result<std::unique_ptr<InputStream>> OpenSourceView(const BlobDescriptor& descriptor) const;

    /// Open a new stream on the file a descriptor with a dynamic length (-1) references, from its
    /// offset to the end of the file as of this open. An offset past the end of the file fails the
    /// open.
    Result<BlobCopySource> OpenToEnd(const BlobDescriptor& descriptor) const;

    /// Close and release the source stream, if any.
    Status CloseSource();

    /// Release the source stream after a failure, ignoring a failure to close it.
    void DiscardSource();

    /// Convert a file that FileSystem::Exists reported as absent to a NULL element: count it and
    /// return a null stream. Only reached under `write_null_on_missing_file_`, which callers check.
    BlobCopySource HandleMissingFile(const std::string& blob_uri,
                                     std::optional<int32_t> element_index);

    /// Apply `write_null_on_fetch_failure_` to a failure to reach the referenced data: returns
    /// `status` with the value's context when the option is disabled, and a null stream when it
    /// converts the failure to a NULL element. `blob_uri` is only used for logs and errors.
    Result<BlobCopySource> HandleFetchFailure(const std::string& blob_uri,
                                              std::optional<int32_t> element_index,
                                              const Status& status);

    /// Prefix a failure that is not converted to NULL with `action` and the value being written,
    /// keeping its status code.
    Status AddFailureContext(const Status& status, const std::string& action,
                             std::optional<int32_t> element_index) const;

    /// Describe the value being written for logs and errors: the BLOB field, one element of the
    /// ARRAY<BLOB> field or the value of one entry of the MAP<..., BLOB> field, with its row in the
    /// blob file.
    std::string DescribeValue(std::optional<int32_t> element_index) const;

    /// Describe the key of one entry of the MAP<..., BLOB> field being written for errors.
    std::string DescribeMapKey(int32_t entry_index) const;

    /// Convert the size of a compressed index to the signed 32-bit index length stored after it,
    /// failing when the index is too large for that field.
    Result<int32_t> ToIndexLength(size_t index_size) const;

    Status WriteBytes(const char* data, int64_t length);
    Status WriteWithCrc32(const char* data, int64_t length);

    template <typename T>
    static PAIMON_UNIQUE_PTR<Bytes> IntegerToLittleEndian(T value,
                                                          const std::shared_ptr<MemoryPool>& pool);

 private:
    static constexpr uint32_t kTmpBufferSize = 1024 * 1024;

    uint32_t crc32_ = 0;
    std::vector<int64_t> bin_lengths_;
    std::shared_ptr<OutputStream> out_;
    /// Path of the blob file being written, not of any referenced blob.
    std::string uri_;
    std::shared_ptr<BlobConsumer> blob_consumer_;
    PAIMON_UNIQUE_PTR<Bytes> tmp_buffer_;
    PAIMON_UNIQUE_PTR<Bytes> magic_number_bytes_;
    PAIMON_UNIQUE_PTR<Bytes> array_magic_number_bytes_;
    PAIMON_UNIQUE_PTR<Bytes> map_magic_number_bytes_;
    std::shared_ptr<arrow::DataType> data_type_;
    std::string blob_field_name_;
    bool is_map_blob_field_ = false;
    std::shared_ptr<FileSystem> fs_;
    std::shared_ptr<MemoryPool> pool_;
    std::shared_ptr<Metrics> metrics_;
    /// Stream on the file referenced by the last descriptor with a known length, kept open for
    /// the next such descriptor that references the same file, as Java's
    /// ReusingBlobRefStreamProvider does. Released when such a descriptor references another file
    /// or a range it cannot serve, after a failed copy, and on Finish().
    std::shared_ptr<InputStream> source_;
    std::string source_uri_;
    bool write_null_on_missing_file_ = false;
    bool write_null_on_fetch_failure_ = false;
    uint64_t null_on_missing_file_count_ = 0;
    uint64_t null_on_fetch_failure_count_ = 0;
    std::unique_ptr<Logger> logger_;
};

}  // namespace paimon::blob
