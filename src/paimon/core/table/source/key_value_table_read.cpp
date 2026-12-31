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

#include "paimon/core/table/source/key_value_table_read.h"

#include <map>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "paimon/common/reader/blob_view_resolving_batch_reader.h"
#include "paimon/common/reader/concat_batch_reader.h"
#include "paimon/common/table/special_fields.h"
#include "paimon/common/types/data_field.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/common/utils/scope_guard.h"
#include "paimon/core/global_index/indexed_split_impl.h"
#include "paimon/core/io/merged_key_value_record_reader.h"
#include "paimon/core/key_value.h"
#include "paimon/core/mergetree/compact/merge_function.h"
#include "paimon/core/mergetree/compact/reducer_merge_function_wrapper.h"
#include "paimon/core/operation/merge_file_split_read.h"
#include "paimon/core/operation/raw_file_split_read.h"
#include "paimon/core/realtime/realtime_context_impl.h"
#include "paimon/core/realtime/realtime_primary_key_reader.h"
#include "paimon/core/realtime/realtime_reader.h"
#include "paimon/core/realtime/realtime_schema_layout.h"
#include "paimon/core/realtime/realtime_store_read_pipeline.h"
#include "paimon/core/table/source/data_split_impl.h"
#include "paimon/core/table/source/pk_count_reader.h"
#include "paimon/core/table/source/projection_batch_reader.h"
#include "paimon/core/table/source/realtime_split.h"
#include "paimon/core/table/source/table_read_utils.h"
#include "paimon/core/table/source/topk_batch_reader.h"
#include "paimon/core/utils/blob_view_lookup.h"
#include "paimon/core/utils/nested_projection_utils.h"
#include "paimon/core/utils/primary_key_table_utils.h"
#include "paimon/predicate/predicate_utils.h"
#include "paimon/status.h"

namespace paimon {
class DataSplit;
class Executor;
class FileStorePathFactory;
class InternalReadContext;
class MemoryPool;
struct ColumnarBatchContext;

namespace {

Result<std::shared_ptr<arrow::Schema>> CreateRealtimePrimaryKeyLogicalSchema(
    const std::shared_ptr<arrow::Schema>& key_schema,
    const std::shared_ptr<arrow::Schema>& value_schema) {
    arrow::FieldVector query_value_fields;
    query_value_fields.reserve(key_schema->num_fields() + value_schema->num_fields());
    std::unordered_set<int32_t> field_ids;
    for (const std::shared_ptr<arrow::Field>& field : key_schema->fields()) {
        PAIMON_ASSIGN_OR_RAISE(int32_t field_id, NestedProjectionUtils::GetPaimonFieldId(field));
        if (field_ids.insert(field_id).second) {
            query_value_fields.push_back(field);
        }
    }
    for (const std::shared_ptr<arrow::Field>& field : value_schema->fields()) {
        PAIMON_ASSIGN_OR_RAISE(int32_t field_id, NestedProjectionUtils::GetPaimonFieldId(field));
        if (field_ids.insert(field_id).second) {
            query_value_fields.push_back(field);
        }
    }
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<RealtimeSchemaLayout> schema_layout,
        RealtimeSchemaLayout::Create(RealtimeStoreMode::PRIMARY_KEY,
                                     arrow::schema(std::move(query_value_fields))));
    return schema_layout->QuerySchema();
}

Result<std::vector<std::unique_ptr<KeyValueRecordReader>>> CreateMemoryReaders(
    const std::shared_ptr<RealtimeSplit>& split, const RealtimePartitionBucketView& memory,
    const std::shared_ptr<arrow::Schema>& logical_schema,
    const std::shared_ptr<arrow::Schema>& key_schema,
    const std::shared_ptr<arrow::Schema>& value_schema,
    const std::shared_ptr<FieldsComparator>& key_comparator,
    const std::shared_ptr<InternalReadContext>& context,
    const std::shared_ptr<MemoryPool>& memory_pool) {
    std::shared_ptr<arrow::Schema> table_write_schema =
        context->GetTableSchema()->LogicalArrowSchema();
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<RealtimeSchemaLayout> schema_layout,
        RealtimeSchemaLayout::Create(RealtimeStoreMode::PRIMARY_KEY, table_write_schema));
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<RealtimeStoreReadPipeline> pipeline,
        RealtimeStoreReadPipeline::Create(logical_schema, *schema_layout, memory_pool,
                                          context->GetArrowMemoryPool()));
    const std::shared_ptr<arrow::Schema>& store_read_schema = pipeline->StoreReadSchema();
    auto c_schema = std::make_unique<ArrowSchema>();
    PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow::ExportSchema(*store_read_schema, c_schema.get()));
    ScopeGuard schema_guard([schema = c_schema.get()]() { ArrowSchemaRelease(schema); });
    std::map<std::string, int32_t> primary_key_name_to_index;
    for (const std::shared_ptr<arrow::Field>& key_field : key_schema->fields()) {
        int32_t field_index = schema_layout->StoreWriteSchema()->GetFieldIndex(key_field->name());
        if (field_index < 0) {
            return Status::Invalid(
                "primary key field is missing from real-time store write schema: ",
                key_field->name());
        }
        primary_key_name_to_index.emplace(key_field->name(), field_index);
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Predicate> primary_key_predicate,
                           PredicateUtils::CreatePickedFieldFilter(context->GetPredicate(),
                                                                   primary_key_name_to_index));
    RealtimeQueryContext query_context{
        c_schema.get(),
        std::move(primary_key_predicate),
        OffsetRange(split->CommittedEndOffset(), split->MemoryEndOffset()),
        context->GetCoreOptions().GetReadBatchSize(),
        /*selection=*/nullptr,
        /*offset_deletions=*/nullptr,
        /*enable_index_pruning=*/true};
    PAIMON_ASSIGN_OR_RAISE(std::vector<std::unique_ptr<BatchReader>> batch_readers,
                           memory.store->CreateQueryReaders(memory.read_view, query_context));
    PAIMON_ASSIGN_OR_RAISE(
        std::vector<std::unique_ptr<KeyValueRecordReader>> realtime_primary_key_readers,
        RealtimePrimaryKeyReaderFactory::CreateForQuery(
            std::move(batch_readers),
            OffsetRange(split->CommittedEndOffset(), split->MemoryEndOffset()), key_schema,
            value_schema, memory_pool, *pipeline));
    std::vector<std::unique_ptr<KeyValueRecordReader>> result;
    result.reserve(realtime_primary_key_readers.size());
    for (std::unique_ptr<KeyValueRecordReader>& realtime_primary_key_reader :
         realtime_primary_key_readers) {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<MergeFunction> merge,
                               PrimaryKeyTableUtils::CreateMergeFunction(
                                   value_schema, context->GetTableSchema()->PrimaryKeys(),
                                   context->GetCoreOptions(), memory_pool));
        result.push_back(std::make_unique<MergedKeyValueRecordReader>(
            std::move(realtime_primary_key_reader), key_comparator,
            std::make_shared<ReducerMergeFunctionWrapper>(std::move(merge))));
    }
    return result;
}

}  // namespace

KeyValueTableRead::KeyValueTableRead(
    std::vector<std::unique_ptr<SplitRead>>&& split_reads,
    const std::shared_ptr<FileStorePathFactory>& path_factory,
    const std::shared_ptr<InternalReadContext>& context,
    const std::shared_ptr<arrow::Schema>& realtime_primary_key_logical_schema,
    bool force_keep_delete, const std::shared_ptr<MemoryPool>& memory_pool,
    const std::shared_ptr<Executor>& executor)
    : split_reads_(std::move(split_reads)),
      path_factory_(path_factory),
      context_(context),
      realtime_primary_key_logical_schema_(realtime_primary_key_logical_schema),
      force_keep_delete_(force_keep_delete),
      memory_pool_(memory_pool),
      executor_(executor) {}

Result<std::unique_ptr<KeyValueTableRead>> KeyValueTableRead::Create(
    const std::shared_ptr<FileStorePathFactory>& path_factory,
    const std::shared_ptr<InternalReadContext>& context, bool force_keep_delete,
    const std::shared_ptr<MemoryPool>& memory_pool, const std::shared_ptr<Executor>& executor) {
    auto raw_file_split_read =
        std::make_unique<RawFileSplitRead>(path_factory, context, memory_pool, executor);
    std::vector<std::unique_ptr<SplitRead>> split_reads;
    split_reads.emplace_back(std::move(raw_file_split_read));
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<MergeFileSplitRead> merge_file_split_read,
        MergeFileSplitRead::Create(path_factory, context, memory_pool, executor));
    std::shared_ptr<arrow::Schema> realtime_primary_key_logical_schema;
    if (context->GetRealtimeContext()) {
        PAIMON_ASSIGN_OR_RAISE(
            realtime_primary_key_logical_schema,
            CreateRealtimePrimaryKeyLogicalSchema(merge_file_split_read->GetKeySchema(),
                                                  merge_file_split_read->GetValueSchema()));
    }
    merge_file_split_read->ForceKeepDelete(force_keep_delete);
    split_reads.emplace_back(std::move(merge_file_split_read));

    return std::unique_ptr<KeyValueTableRead>(new KeyValueTableRead(
        std::move(split_reads), path_factory, context, realtime_primary_key_logical_schema,
        force_keep_delete, memory_pool, executor));
}

void KeyValueTableRead::ForceKeepDelete(bool force_keep_delete) {
    force_keep_delete_ = force_keep_delete;
    for (const auto& read : split_reads_) {
        auto* merge_read = dynamic_cast<MergeFileSplitRead*>(read.get());
        if (merge_read != nullptr) {
            merge_read->ForceKeepDelete(force_keep_delete);
        }
    }
}

Result<std::unique_ptr<BatchReader>> KeyValueTableRead::CreateReader(
    const std::shared_ptr<Split>& split) {
    return CreateReader(std::vector<std::shared_ptr<Split>>{split});
}

Result<std::unique_ptr<BatchReader>> KeyValueTableRead::CreateDiskReader(
    const std::shared_ptr<Split>& split) {
    std::shared_ptr<Split> dispatch_split = split;
    if (auto indexed_split = std::dynamic_pointer_cast<IndexedSplitImpl>(split)) {
        PAIMON_RETURN_NOT_OK(indexed_split->Validate());
        if (!indexed_split->Scores().empty()) {
            // TODO(wangyong9999): Propagate indexed scores through the primary-key
            // physical-position read path.
            return Status::NotImplemented(
                "Primary-key reads do not support scored indexed splits yet.");
        }
        // Primary-key indexed splits carry physical positions and are routed independently
        // of the inner split's raw-convertible marker, matching Java's dedicated provider.
        const std::shared_ptr<DataSplit>& inner_split = indexed_split->GetDataSplit();
        if (!force_keep_delete_) {
            bool has_raw_reader = false;
            for (const auto& read : split_reads_) {
                if (dynamic_cast<RawFileSplitRead*>(read.get()) != nullptr) {
                    has_raw_reader = true;
                    PAIMON_ASSIGN_OR_RAISE(bool matched,
                                           read->Match(indexed_split, /*force_keep_delete=*/false));
                    if (matched) {
                        return read->CreateReader(indexed_split);
                    }
                    // A manually supplied or deserialized indexed split can still reference
                    // legacy files. Preserve merge semantics when raw-read safety is uncertain.
                    dispatch_split = inner_split;
                    break;
                }
            }
            if (!has_raw_reader) {
                return Status::Invalid(
                    "create reader failed, primary-key indexed split has no raw reader.");
            }
        } else {
            // Keeping delete rows is incompatible with physical-position pruning. Reading the
            // inner split through the normal merge path preserves correctness.
            dispatch_split = inner_split;
        }
    }
    auto data_split = std::dynamic_pointer_cast<DataSplit>(dispatch_split);
    if (!data_split) {
        return Status::Invalid("split cannot be casted to DataSplit");
    }
    for (const auto& read : split_reads_) {
        PAIMON_ASSIGN_OR_RAISE(bool matched, read->Match(data_split, force_keep_delete_));
        if (matched) {
            return read->CreateReader(data_split);
        }
    }
    return Status::Invalid("create reader failed, not read match with data split.");
}

Result<std::unique_ptr<BatchReader>> KeyValueTableRead::CreateReader(
    const std::vector<std::shared_ptr<Split>>& splits) {
    PAIMON_ASSIGN_OR_RAISE(
        std::shared_ptr<KeyValueTableRead> owned_read,
        Create(path_factory_, context_, force_keep_delete_, memory_pool_, executor_));
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<BatchReader> reader,
        TableReadUtils::CreateLazyReader(
            splits,
            [owned_read](const std::shared_ptr<Split>& split) {
                return owned_read->CreateSplitReader(
                    [&](KeyValueTableRead& read) { return read.CreateDiskReader(split); });
            },
            [owned_read](const std::shared_ptr<RealtimeSplit>& split,
                         const RealtimePartitionBucketView& view) {
                return owned_read->CreateSplitReader([&](KeyValueTableRead& read) {
                    return read.CreateRealtimeReader(split, view);
                });
            },
            *context_));
    reader = TopKBatchReader::ApplyTopkReaderIfNeeded(std::move(reader), *context_);
    return ProjectionBatchReader::ApplyOutputProjectionIfNeeded(std::move(reader), *context_);
}

Result<std::unique_ptr<BatchReader>> KeyValueTableRead::CreateSplitReader(
    const std::function<Result<std::unique_ptr<BatchReader>>(KeyValueTableRead&)>& open_reader) {
    auto view_schema = BlobViewLookup::GetBlobViewSchema(
        context_->GetCoreOptions(), context_->GetReadSchemaPlan()->GetOutputSchema());
    if (!view_schema) {
        return open_reader(*this);
    }

    // Use the same split dispatch for both passes so overwritten MOR values and rows
    // removed by deletion vectors never contribute references to the lookup.
    auto prescan_context = context_;
    if (!context_->EnablePredicateFilter() && !context_->EnablePreciseFileIndexEvaluate() &&
        !context_->HasVectorOrFullTextSearch()) {
        PAIMON_ASSIGN_OR_RAISE(prescan_context,
                               InternalReadContext::CreateWithSchema(context_, view_schema));
    }
    PAIMON_ASSIGN_OR_RAISE(
        std::unique_ptr<KeyValueTableRead> prescan_read,
        Create(path_factory_, prescan_context, force_keep_delete_, memory_pool_, executor_));
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<BatchReader> prescan_reader, open_reader(*prescan_read));
    auto view_fields = view_schema->field_names();
    PAIMON_ASSIGN_OR_RAISE(
        BlobViewResolver resolver,
        BlobViewLookup::CreateResolver(std::move(prescan_reader), view_fields,
                                       context_->CreateDependencyCatalogContext(), memory_pool_,
                                       executor_));
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<BatchReader> reader, open_reader(*this));
    return std::make_unique<BlobViewResolvingBatchReader>(std::move(reader), std::move(view_fields),
                                                          std::move(resolver),
                                                          context_->GetArrowMemoryPool());
}

Result<std::unique_ptr<BatchReader>> KeyValueTableRead::CreateRealtimeReader(
    const std::shared_ptr<RealtimeSplit>& realtime_split,
    const RealtimePartitionBucketView& memory) {
    for (const std::unique_ptr<SplitRead>& read : split_reads_) {
        auto* merge_read = dynamic_cast<MergeFileSplitRead*>(read.get());
        if (merge_read) {
            PAIMON_ASSIGN_OR_RAISE(
                std::vector<std::unique_ptr<KeyValueRecordReader>> memory_readers,
                CreateMemoryReaders(realtime_split, memory, realtime_primary_key_logical_schema_,
                                    merge_read->GetKeySchema(), merge_read->GetValueSchema(),
                                    merge_read->GetKeyComparator(), context_,
                                    context_->GetMemoryPool()));
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<BatchReader> reader,
                                   merge_read->CreateRealtimeReader(realtime_split->DiskSplits(),
                                                                    std::move(memory_readers)));
            PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<RealtimeReader> realtime_reader,
                                   RealtimeReader::Create(memory.read_view, std::move(reader)));
            return std::unique_ptr<BatchReader>(std::move(realtime_reader));
        }
    }
    return Status::Invalid("create reader failed, merge file split read not found");
}

Result<std::unique_ptr<CountReader>> KeyValueTableRead::CreateCountReader(
    const std::vector<std::shared_ptr<Split>>& splits) {
    for (const std::shared_ptr<Split>& split : splits) {
        if (std::dynamic_pointer_cast<RealtimeSplit>(split)) {
            return Status::NotImplemented(
                "CreateCountReader does not support process-local real-time splits");
        }
    }
    if (context_->EnablePreciseFileIndexEvaluate()) {
        return Status::NotImplemented(
            "CreateCountReader does not support precise file-index evaluation");
    }
    if (context_->GetPredicate() != nullptr) {
        return Status::NotImplemented(
            "CreateCountReader with predicate pushdown is not supported yet");
    }

    if (force_keep_delete_) {
        return Status::NotImplemented("CreateCountReader with force_keep_delete is not supported");
    }

    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<PKCountReader> pk_count_reader,
                           PKCountReader::Create(splits, path_factory_, context_,
                                                 context_->GetMemoryPool(), executor_));

    return pk_count_reader;
}

}  // namespace paimon
