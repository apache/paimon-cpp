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

#include "paimon/format/blob/video_reader_builder.h"
#include "paimon/format/file_format.h"

namespace paimon::blob {

class VideoFileFormat : public FileFormat {
 public:
    explicit VideoFileFormat(bool emit_placeholder_sentinel)
        : emit_placeholder_sentinel_(emit_placeholder_sentinel) {}

    const std::string& Identifier() const override {
        static const std::string identifier = "video";
        return identifier;
    }

    Result<std::unique_ptr<ReaderBuilder>> CreateReaderBuilder(int32_t batch_size) const override {
        return std::make_unique<VideoReaderBuilder>(batch_size, emit_placeholder_sentinel_);
    }

    Result<std::unique_ptr<WriterBuilder>> CreateWriterBuilder(::ArrowSchema*,
                                                               int32_t) const override {
        return Status::NotImplemented("video writing is not supported");
    }

    Result<std::unique_ptr<FormatStatsExtractor>> CreateStatsExtractor(
        ::ArrowSchema*) const override {
        return Status::NotImplemented("video stats extraction is not supported");
    }

 private:
    bool emit_placeholder_sentinel_;
};

}  // namespace paimon::blob
