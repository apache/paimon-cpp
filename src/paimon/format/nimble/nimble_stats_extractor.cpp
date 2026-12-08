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
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#include "paimon/format/nimble/nimble_stats_extractor.h"

#include <algorithm>
#include <limits>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "paimon/format/nimble/nimble_decoder.h"
#include "paimon/format/nimble/nimble_schema.h"
#include "paimon/format/nimble/nimble_stats.h"
#include "paimon/format/nimble/nimble_tablet_reader.h"
#include "paimon/fs/file_system.h"

namespace paimon::nimble {

namespace {

/// The Nimble schema tree of `tablet`, checked to hold the fields of `schema` in types they can be
/// read in.
Result<std::unique_ptr<SchemaNode>> MatchSchema(const arrow::Schema& schema,
                                                const TabletReader& tablet) {
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SchemaNode> root,
                           ParseSchemaTree(tablet.schema_nodes()));
    PAIMON_ASSIGN_OR_RAISE(std::vector<const SchemaNode*> nodes,
                           MatchTopLevelFields(schema, *root));
    for (int32_t i = 0; i < schema.num_fields(); ++i) {
        PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<arrow::DataType> type,
                               AlignArrowType(schema.field(i)->type(), *nodes[i]));
        PAIMON_RETURN_NOT_OK(CheckArrowType(type, *nodes[i]));
    }
    return root;
}

}  // namespace

Result<std::pair<ColumnStatsVector, FormatStatsExtractor::FileInfo>>
NimbleStatsExtractor::ExtractWithFileInfo(const std::shared_ptr<FileSystem>& file_system,
                                          const std::string& path,
                                          const std::shared_ptr<MemoryPool>& /*pool*/) {
    if (file_system == nullptr || schema_ == nullptr) {
        return Status::Invalid("Nimble stats extractor requires a file system and a schema");
    }
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<InputStream> input, file_system->Open(path));
    // Opening the tablet and reading its chunk or vectorized statistics name the file in their
    // errors; the other steps are named here.
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TabletReader> tablet, TabletReader::Open(input));
    Result<std::unique_ptr<SchemaNode>> root = MatchSchema(*schema_, *tablet);
    if (!root.ok()) {
        return root.status().WithMessage("Nimble file ", tablet->FileUri(),
                                         ", schema: ", root.status().message());
    }
    // The vectorized statistics, read when needed: I/O errors fail the extraction, statistics
    // that cannot be converted are not used.
    std::optional<ColumnStatsVector> vectorized;
    bool vectorized_read = false;
    auto read_vectorized = [&]() -> Status {
        if (vectorized_read) {
            return Status::OK();
        }
        vectorized_read = true;
        PAIMON_ASSIGN_OR_RAISE(std::optional<std::string> section, tablet->ReadVectorizedStats());
        if (!section) {
            return Status::OK();
        }
        DecodeArena arena;
        // Statistics streams are encoded with a fixed-width row count.
        Decoder decoder(/*varint_row_count=*/false, &arena);
        Result<ColumnStatsVector> converted = BuildColumnStatsFromVectorizedStats(
            *schema_, *root.value(), tablet->RowCount(), *section, decoder);
        if (converted.ok()) {
            vectorized = std::move(converted).value();
        } else {
            PAIMON_LOG_DEBUG(logger_,
                             "Nimble file %s (chunk statistics version %u) does not use its "
                             "vectorized statistics: %s",
                             tablet->FileUri().c_str(), tablet->ChunkStatsVersion(),
                             converted.status().ToString().c_str());
        }
        return Status::OK();
    };
    std::optional<ColumnStatsVector> column_stats;
    if (tablet->ChunkStatsVersion() < 2) {
        // Version 1 chunk statistics have no bounds, and files without chunk statistics have
        // none, so the vectorized statistics come first.
        PAIMON_RETURN_NOT_OK(read_vectorized());
        column_stats = std::exchange(vectorized, std::nullopt);
    }
    if (!column_stats) {
        PAIMON_ASSIGN_OR_RAISE(std::vector<StripeStats> stripes, tablet->ReadAllStripeStats());
        ChunkStatsGaps gaps;
        Result<ColumnStatsVector> stats = BuildColumnStats(*schema_, *root.value(), stripes, &gaps);
        if (!stats.ok()) {
            return stats.status().WithMessage("Nimble file ", tablet->FileUri(),
                                              ", statistics: ", stats.status().message());
        }
        column_stats = std::move(stats).value();
        for (const InconsistentStreamStats& inconsistent : gaps.inconsistent) {
            PAIMON_LOG_DEBUG(logger_,
                             "Nimble file %s (chunk statistics version %u), stripe %zu, stream "
                             "%u: %s; the statistics are not used",
                             tablet->FileUri().c_str(), tablet->ChunkStatsVersion(),
                             inconsistent.stripe, inconsistent.stream, inconsistent.reason.c_str());
        }
        // A writer may record chunk statistics for some stripe groups only, as the reference
        // writer can, or record ones that disagree with a stripe. A column they do not cover in
        // every stripe takes the vectorized statistics of the whole file instead, when the file
        // has usable ones.
        if (std::find(gaps.incomplete.begin(), gaps.incomplete.end(), true) !=
            gaps.incomplete.end()) {
            PAIMON_RETURN_NOT_OK(read_vectorized());
            if (vectorized) {
                for (size_t i = 0; i < gaps.incomplete.size(); ++i) {
                    if (gaps.incomplete[i]) {
                        (*column_stats)[i] = std::move((*vectorized)[i]);
                    }
                }
            }
        }
    }
    if (tablet->RowCount() > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        return Status::Invalid("Nimble file ", tablet->FileUri(), ": row count ",
                               tablet->RowCount(), " exceeds int64 range");
    }
    PAIMON_RETURN_NOT_OK(input->Close());
    return std::make_pair(std::move(column_stats).value(),
                          FileInfo(static_cast<int64_t>(tablet->RowCount())));
}

}  // namespace paimon::nimble
