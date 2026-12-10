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

#include "paimon/testing/mock/mock_search_file_index.h"

#include <map>

#include "arrow/c/bridge.h"
#include "paimon/common/file_index/empty/empty_file_index_reader.h"
#include "paimon/common/file_index/file_index_format_utils.h"
#include "paimon/common/io/byte_array_output_stream.h"
#include "paimon/common/io/data_output_stream.h"
#include "paimon/common/io/memory_segment_output_stream.h"
#include "paimon/common/io/offset_input_stream.h"
#include "paimon/common/predicate/full_text_match_predicate.h"
#include "paimon/common/utils/arrow/status_utils.h"
#include "paimon/factories/factory.h"
#include "paimon/file_index/file_index_result.h"
#include "paimon/io/data_input_stream.h"
#include "paimon/memory/bytes.h"
#include "paimon/predicate/full_text_match.h"
#include "paimon/predicate/full_text_search.h"
#include "paimon/predicate/vector_search.h"

namespace paimon::test {

MockSearchFileIndexReader::MockSearchFileIndexReader(
    std::string field_name, SearchIndexType index_type, MockSearchFileIndex::ScoredRows rows,
    std::shared_ptr<MockSearchFileIndex::Statistics> statistics)
    : field_name_(std::move(field_name)),
      index_type_(index_type),
      rows_(std::move(rows)),
      statistics_(std::move(statistics)) {}

MockSearchFileIndexReader::MockSearchFileIndexReader(
    std::string field_name, SearchIndexType index_type, MockSearchFileIndex::QueryMatches queries,
    std::shared_ptr<MockSearchFileIndex::Statistics> statistics)
    : field_name_(std::move(field_name)),
      index_type_(index_type),
      queries_(std::move(queries)),
      statistics_(std::move(statistics)) {}

bool MockSearchFileIndexReader::SupportsSearch(SearchType search_type) const {
    return index_type_ == SearchIndexType::VECTOR ? search_type == SearchType::VECTOR_SEARCH
                                                  : search_type == SearchType::FULL_TEXT_MATCH ||
                                                        search_type == SearchType::FULL_TEXT_SEARCH;
}

const MockSearchFileIndex::ScoredRows& MockSearchFileIndexReader::GetRows(
    const std::string& query) const {
    auto iter = queries_.find(query);
    return iter == queries_.end() ? rows_ : iter->second.rows;
}

std::optional<double> MockSearchFileIndexReader::EstimateSelectivity(
    const std::shared_ptr<LeafPredicate>& predicate) const {
    auto full_text = std::dynamic_pointer_cast<FullTextMatchPredicate>(predicate);
    if (!full_text) {
        return std::nullopt;
    }
    auto iter = queries_.find(full_text->GetFullTextMatch()->query);
    return iter == queries_.end() ? std::nullopt : iter->second.selectivity;
}

Result<std::shared_ptr<FileIndexResult>> MockSearchFileIndexReader::MakeResult(
    const std::map<int32_t, float>& selected, bool needs_scores) const {
    if (needs_scores) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<ScoredFileIndexResult> result,
                               MakeScoredResult(selected, /*is_exact=*/true));
        return result;
    }
    RoaringBitmap32 positions;
    for (const auto& [row_id, score] : selected) {
        positions.Add(row_id);
    }
    return std::make_shared<BitmapIndexResult>(
        [bitmap = std::move(positions)]() -> Result<RoaringBitmap32> { return bitmap; },
        /*is_exact=*/true);
}

Result<std::shared_ptr<ScoredFileIndexResult>> MockSearchFileIndexReader::MakeScoredResult(
    const std::map<int32_t, float>& selected, bool is_exact) const {
    RoaringBitmap32 positions;
    std::vector<float> scores;
    for (const auto& [row_id, score] : selected) {
        positions.Add(row_id);
        scores.push_back(score);
    }
    return ScoredFileIndexResult::Create(std::move(positions), std::move(scores), is_exact);
}

Result<FileIndexWindowResult> MockSearchFileIndexReader::EvaluateWindow(
    const std::shared_ptr<LeafPredicate>& predicate, const RoaringBitmap32* candidates,
    uint64_t start, uint64_t end, bool needs_scores) {
    auto full_text = std::dynamic_pointer_cast<FullTextMatchPredicate>(predicate);
    if (index_type_ != SearchIndexType::FULL_TEXT || !full_text ||
        (statistics_ && !statistics_->supports_windows)) {
        return FileIndexReader::EvaluateWindow(predicate, candidates, start, end, needs_scores);
    }
    const auto& match = full_text->GetFullTextMatch();
    if (statistics_) {
        statistics_->executions.push_back(
            {field_name_, match->query, needs_scores,
             candidates ? std::make_optional(RoaringBitmap64(*candidates)) : std::nullopt,
             std::make_pair(start, end)});
    }
    std::map<int32_t, float> selected;
    std::optional<uint64_t> next;
    for (const auto& [row_id, score] : GetRows(match->query)) {
        if (match->include_row_ids && !match->include_row_ids->Contains(row_id)) {
            continue;
        }
        uint64_t row = static_cast<uint64_t>(row_id);
        if (row >= end) {
            if (!next || row < *next) {
                next = row;
            }
        } else if (row >= start && (!candidates || candidates->Contains(row_id))) {
            selected.emplace(row_id, score);
        }
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<FileIndexResult> result,
                           MakeResult(selected, needs_scores));
    return FileIndexWindowResult{std::move(result), next};
}

Result<std::shared_ptr<FileIndexResult>> MockSearchFileIndexReader::VisitFullTextMatch(
    const std::shared_ptr<FullTextMatch>& match, bool needs_scores) {
    if (index_type_ != SearchIndexType::FULL_TEXT) {
        return FileIndexReader::VisitFullTextMatch(match, needs_scores);
    }
    if (match->field_name != field_name_) {
        return Status::Invalid("Mock full-text match field does not match the indexed field");
    }
    if (statistics_) {
        statistics_->executions.push_back(
            {field_name_, match->query, needs_scores, match->include_row_ids});
    }
    std::map<int32_t, float> selected;
    for (const auto& [row_id, score] : GetRows(match->query)) {
        if (!match->include_row_ids || match->include_row_ids->Contains(row_id)) {
            selected.emplace(row_id, score);
        }
    }
    return MakeResult(selected, needs_scores);
}

Result<std::shared_ptr<ScoredFileIndexResult>> MockSearchFileIndexReader::VisitVectorSearch(
    const std::shared_ptr<VectorSearch>& search) {
    if (index_type_ != SearchIndexType::VECTOR) {
        return FileIndexReader::VisitVectorSearch(search);
    }
    if (search->field_name != field_name_) {
        return Status::Invalid("Mock vector search field does not match the indexed field");
    }
    if (distance_type_ && search->distance_type && *distance_type_ != *search->distance_type) {
        return Status::Invalid("distance type for index and search not match");
    }
    if (statistics_) {
        statistics_->executions.push_back({field_name_, "", true});
    }
    std::map<int32_t, float> selected;
    for (const auto& [row_id, score] : rows_) {
        if (selected.size() >= static_cast<size_t>(search->limit)) {
            break;
        }
        if (!search->pre_filter || search->pre_filter(row_id)) {
            selected.emplace(row_id, score);
        }
    }
    return MakeScoredResult(selected, /*is_exact=*/true);
}

Result<std::shared_ptr<ScoredFileIndexResult>> MockSearchFileIndexReader::VisitFullTextSearch(
    const std::shared_ptr<FullTextSearch>& search) {
    if (index_type_ != SearchIndexType::FULL_TEXT) {
        return FileIndexReader::VisitFullTextSearch(search);
    }
    if (search->field_name != field_name_) {
        return Status::Invalid("Mock full-text search field does not match the indexed field");
    }
    if (statistics_) {
        statistics_->executions.push_back(
            {field_name_, search->query, true, search->include_row_ids});
    }
    std::map<int32_t, float> selected;
    for (const auto& [row_id, score] : GetRows(search->query)) {
        if (selected.size() >= static_cast<size_t>(search->limit)) {
            break;
        }
        if (!search->include_row_ids || search->include_row_ids->Contains(row_id)) {
            selected.emplace(row_id, score);
        }
    }
    return MakeScoredResult(selected, /*is_exact=*/true);
}

MockSearchFileIndexer::MockSearchFileIndexer(
    SearchIndexType index_type, std::shared_ptr<MockSearchFileIndex::Statistics> statistics)
    : index_type_(index_type), statistics_(std::move(statistics)) {}

std::shared_ptr<FileIndexReader> MockSearchFileIndexer::CreateEmptyReader() const {
    using SearchType = FileIndexReader::SearchType;
    std::vector<SearchType> search_types =
        index_type_ == SearchIndexType::VECTOR
            ? std::vector<SearchType>{SearchType::VECTOR_SEARCH}
            : std::vector<SearchType>{SearchType::FULL_TEXT_MATCH, SearchType::FULL_TEXT_SEARCH};
    return std::make_shared<EmptyFileIndexReader>(std::move(search_types));
}

Result<std::shared_ptr<FileIndexReader>> MockSearchFileIndexer::CreateReader(
    ::ArrowSchema* c_schema, int64_t start, int64_t length,
    const std::shared_ptr<InputStream>& input, const std::shared_ptr<MemoryPool>&) const {
    PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(std::shared_ptr<arrow::Schema> schema,
                                      arrow::ImportSchema(c_schema));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<OffsetInputStream> payload,
                           OffsetInputStream::Create(input, length, start));
    DataInputStream data_input(payload);
    PAIMON_ASSIGN_OR_RAISE(int32_t count, data_input.ReadValue<int32_t>());
    const bool has_configured_metric = count == -2;
    std::optional<VectorSearch::DistanceType> distance_type;
    if (has_configured_metric) {
        PAIMON_ASSIGN_OR_RAISE(int32_t metric, data_input.ReadValue<int32_t>());
        if (metric != 0) {
            distance_type = static_cast<VectorSearch::DistanceType>(metric);
        }
        PAIMON_ASSIGN_OR_RAISE(count, data_input.ReadValue<int32_t>());
    }
    if (count == -1) {
        PAIMON_ASSIGN_OR_RAISE(int32_t query_count, data_input.ReadValue<int32_t>());
        MockSearchFileIndex::QueryMatches queries;
        for (int32_t i = 0; i < query_count; ++i) {
            PAIMON_ASSIGN_OR_RAISE(std::string query, data_input.ReadString());
            PAIMON_ASSIGN_OR_RAISE(double estimate, data_input.ReadValue<double>());
            PAIMON_ASSIGN_OR_RAISE(int32_t row_count, data_input.ReadValue<int32_t>());
            MockSearchFileIndex::QueryResult result;
            if (estimate >= 0.0) {
                result.selectivity = estimate;
            }
            for (int32_t j = 0; j < row_count; ++j) {
                PAIMON_ASSIGN_OR_RAISE(int32_t row_id, data_input.ReadValue<int32_t>());
                PAIMON_ASSIGN_OR_RAISE(float score, data_input.ReadValue<float>());
                result.rows.emplace_back(row_id, score);
            }
            queries.emplace(std::move(query), std::move(result));
        }
        return std::make_shared<MockSearchFileIndexReader>(schema->field(0)->name(), index_type_,
                                                           std::move(queries), statistics_);
    }
    MockSearchFileIndex::ScoredRows rows;
    for (int32_t i = 0; i < count; ++i) {
        PAIMON_ASSIGN_OR_RAISE(int32_t row_id, data_input.ReadValue<int32_t>());
        PAIMON_ASSIGN_OR_RAISE(float score, data_input.ReadValue<float>());
        rows.emplace_back(row_id, score);
    }
    auto reader = std::make_shared<MockSearchFileIndexReader>(schema->field(0)->name(), index_type_,
                                                              std::move(rows), statistics_);
    if (has_configured_metric) {
        reader->SetVectorSearchDistanceType(distance_type);
    }
    return reader;
}

Result<std::shared_ptr<FileIndexWriter>> MockSearchFileIndexer::CreateWriter(
    ::ArrowSchema*, const std::shared_ptr<MemoryPool>&) const {
    return Status::NotImplemented("Mock search file index is read-only");
}

const char* MockVectorSearchFileIndexFactory::Identifier() const {
    return MockSearchFileIndex::VECTOR_IDENTIFIER;
}

Result<std::unique_ptr<FileIndexer>> MockVectorSearchFileIndexFactory::Create(
    const std::map<std::string, std::string>&) const {
    return std::make_unique<MockSearchFileIndexer>(SearchIndexType::VECTOR, statistics_);
}

const char* MockFullTextSearchFileIndexFactory::Identifier() const {
    return MockSearchFileIndex::FULL_TEXT_IDENTIFIER;
}

Result<std::unique_ptr<FileIndexer>> MockFullTextSearchFileIndexFactory::Create(
    const std::map<std::string, std::string>&) const {
    return std::make_unique<MockSearchFileIndexer>(SearchIndexType::FULL_TEXT, statistics_);
}

REGISTER_PAIMON_FACTORY(MockVectorSearchFileIndexFactory);
REGISTER_PAIMON_FACTORY(MockFullTextSearchFileIndexFactory);

Result<std::unique_ptr<FileIndexer>> OptionsCheckingMockSearchFileIndexFactory::Create(
    const std::map<std::string, std::string>& options) const {
    if (options != expected_options_) {
        return Status::Invalid("Mock search backend received unexpected indexer options");
    }
    return std::make_unique<MockSearchFileIndexer>(index_type_, statistics_);
}

namespace {

std::shared_ptr<ByteArrayOutputStream> MakeOutput(const std::shared_ptr<MemoryPool>& pool) {
    auto segments = std::make_unique<MemorySegmentOutputStream>(
        MemorySegmentOutputStream::DEFAULT_SEGMENT_SIZE, pool);
    return std::make_shared<ByteArrayOutputStream>(std::move(segments));
}

}  // namespace

const char MockSearchFileIndex::VECTOR_IDENTIFIER[] = "mock-vector-search";
const char MockSearchFileIndex::FULL_TEXT_IDENTIFIER[] = "mock-full-text-search";

Result<std::shared_ptr<Bytes>> MockSearchFileIndex::MakePayload(
    const ScoredRows& rows, const std::shared_ptr<MemoryPool>& pool) {
    auto output = MakeOutput(pool);
    DataOutputStream data_output(output);
    PAIMON_RETURN_NOT_OK(data_output.WriteValue<int32_t>(static_cast<int32_t>(rows.size())));
    for (const auto& [row_id, score] : rows) {
        PAIMON_RETURN_NOT_OK(data_output.WriteValue<int32_t>(row_id));
        PAIMON_RETURN_NOT_OK(data_output.WriteValue<float>(score));
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Bytes> payload, output->Finish(pool.get()));
    return payload;
}

Result<std::shared_ptr<Bytes>> MockSearchFileIndex::MakeQueryPayload(
    const QueryMatches& queries, const std::shared_ptr<MemoryPool>& pool) {
    auto output = MakeOutput(pool);
    DataOutputStream data_output(output);
    PAIMON_RETURN_NOT_OK(data_output.WriteValue<int32_t>(-1));
    PAIMON_RETURN_NOT_OK(data_output.WriteValue<int32_t>(static_cast<int32_t>(queries.size())));
    for (const auto& [query, result] : queries) {
        PAIMON_RETURN_NOT_OK(data_output.WriteString(query));
        PAIMON_RETURN_NOT_OK(data_output.WriteValue<double>(result.selectivity.value_or(-1.0)));
        PAIMON_RETURN_NOT_OK(
            data_output.WriteValue<int32_t>(static_cast<int32_t>(result.rows.size())));
        for (const auto& [row_id, score] : result.rows) {
            PAIMON_RETURN_NOT_OK(data_output.WriteValue<int32_t>(row_id));
            PAIMON_RETURN_NOT_OK(data_output.WriteValue<float>(score));
        }
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Bytes> payload, output->Finish(pool.get()));
    return payload;
}

Result<std::shared_ptr<Bytes>> MockSearchFileIndex::MakeQueryIndex(
    const std::string& field_name, const std::string& index_type, const QueryMatches& queries,
    const std::shared_ptr<MemoryPool>& pool) {
    FileIndexFormat::ColumnIndexes indexes;
    PAIMON_ASSIGN_OR_RAISE(indexes[field_name][index_type], MakeQueryPayload(queries, pool));
    return Serialize(indexes, pool);
}

Result<FileIndexFormat::ColumnIndexes> MockSearchFileIndex::ReadIndexes(
    const std::shared_ptr<InputStream>& input, const std::shared_ptr<MemoryPool>& pool) {
    FileIndexFormat::ColumnIndexes indexes;
    if (!input) {
        return indexes;
    }
    DataInputStream in(input);
    PAIMON_RETURN_NOT_OK(in.Seek(0));
    PAIMON_ASSIGN_OR_RAISE(FileIndexFormatUtils::FileIndexEntries entries,
                           FileIndexFormatUtils::ReadIndexEntries(input, pool));
    PAIMON_ASSIGN_OR_RAISE(int64_t length, in.Length());
    for (const auto& [column, types] : entries) {
        for (const auto& [type, bounds] : types) {
            const auto& [offset, size] = bounds;
            if (offset == FileIndexFormat::EMPTY_INDEX_FLAG) {
                indexes[column][type] = nullptr;
                continue;
            }
            if (offset < 0 || offset > length || size < 0 || size > length - offset) {
                return Status::Invalid(
                    "Invalid file index payload bounds while merging test indexes");
            }
            auto bytes = std::make_shared<Bytes>(static_cast<size_t>(size), pool.get());
            PAIMON_RETURN_NOT_OK(in.Seek(offset));
            PAIMON_RETURN_NOT_OK(in.ReadBytes(bytes.get()));
            indexes[column][type] = std::move(bytes);
        }
    }
    return indexes;
}

Result<std::shared_ptr<Bytes>> MockSearchFileIndex::Serialize(
    const FileIndexFormat::ColumnIndexes& indexes, const std::shared_ptr<MemoryPool>& pool) {
    auto output = MakeOutput(pool);
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<FileIndexFormat::Writer> writer,
                           FileIndexFormat::CreateWriter(output, FileIndexFormat::V_1, pool));
    for (const auto& [column, entries] : indexes) {
        for (const auto& [type, bytes] : entries) {
            FileIndexFormat::Writer::PayloadWriter payload;
            if (bytes && bytes->size() > 0) {
                payload = [bytes = bytes](OutputStream* destination) -> Result<bool> {
                    PAIMON_RETURN_NOT_OK(DataOutputStream(destination).WriteBytes(bytes));
                    return true;
                };
            }
            PAIMON_RETURN_NOT_OK(writer->WriteIndex(column, type, payload));
        }
    }
    PAIMON_RETURN_NOT_OK(writer->Finish());
    PAIMON_RETURN_NOT_OK(writer->Close());
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Bytes> bytes, output->Finish(pool.get()));
    return bytes;
}

Result<std::shared_ptr<Bytes>> MockSearchFileIndex::MakeIndex(
    const std::string& field_name, const std::string& index_type, const ScoredRows& rows,
    const std::shared_ptr<MemoryPool>& pool) {
    FileIndexFormat::ColumnIndexes indexes;
    PAIMON_ASSIGN_OR_RAISE(indexes[field_name][index_type], MakePayload(rows, pool));
    return Serialize(indexes, pool);
}

Result<std::shared_ptr<Bytes>> MockSearchFileIndex::MakeVectorIndex(
    const std::string& field_name, const ScoredRows& rows,
    const std::optional<VectorSearch::DistanceType>& distance_type,
    const std::shared_ptr<MemoryPool>& pool) {
    auto output = MakeOutput(pool);
    DataOutputStream data_output(output);
    PAIMON_RETURN_NOT_OK(data_output.WriteValue<int32_t>(-2));
    PAIMON_RETURN_NOT_OK(
        data_output.WriteValue<int32_t>(distance_type ? static_cast<int32_t>(*distance_type) : 0));
    PAIMON_RETURN_NOT_OK(data_output.WriteValue<int32_t>(static_cast<int32_t>(rows.size())));
    for (const auto& [row_id, score] : rows) {
        PAIMON_RETURN_NOT_OK(data_output.WriteValue<int32_t>(row_id));
        PAIMON_RETURN_NOT_OK(data_output.WriteValue<float>(score));
    }
    FileIndexFormat::ColumnIndexes indexes;
    PAIMON_ASSIGN_OR_RAISE(indexes[field_name][VECTOR_IDENTIFIER], output->Finish(pool.get()));
    return Serialize(indexes, pool);
}

}  // namespace paimon::test
