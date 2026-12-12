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

#include "paimon/common/data/blob_defs.h"
#include "paimon/common/utils/options_utils.h"
#include "paimon/factories/factory.h"
#include "paimon/format/blob/video_file_format.h"
#include "paimon/format/file_format_factory.h"

namespace paimon::blob {
class VideoFileFormatFactory : public FileFormatFactory {
 public:
    const char* Identifier() const override {
        return "video";
    }

    Result<std::unique_ptr<FileFormat>> Create(
        const std::map<std::string, std::string>& options) const override {
        PAIMON_ASSIGN_OR_RAISE(bool emit_placeholder_sentinel,
                               OptionsUtils::GetValueFromMap<bool>(
                                   options, BlobDefs::kEmitPlaceholderSentinelKey, false));
        return std::make_unique<VideoFileFormat>(emit_placeholder_sentinel);
    }
};

REGISTER_PAIMON_FACTORY(VideoFileFormatFactory);
}  // namespace paimon::blob
