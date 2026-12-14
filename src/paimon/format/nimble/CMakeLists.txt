# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Nimble file format, implemented natively in C++.

if(PAIMON_ENABLE_NIMBLE)
    set(PAIMON_NIMBLE_FILE_FORMAT
        nimble_column_reader.cpp
        nimble_column_writer.cpp
        nimble_compression.cpp
        nimble_decoder.cpp
        nimble_encoder.cpp
        nimble_file_batch_reader.cpp
        nimble_file_format.cpp
        nimble_file_format_factory.cpp
        nimble_flatbuffers.cpp
        nimble_format_writer.cpp
        nimble_metadata.cpp
        nimble_schema.cpp
        nimble_stats.cpp
        nimble_stats_extractor.cpp
        nimble_tablet_reader.cpp
        nimble_tablet_writer.cpp
        nimble_writer_builder.cpp)

    add_paimon_lib(paimon_nimble_file_format
                   SOURCES
                   ${PAIMON_NIMBLE_FILE_FORMAT}
                   DEPENDENCIES
                   paimon_shared
                   STATIC_LINK_LIBS
                   arrow
                   fmt
                   Threads::Threads
                   SHARED_LINK_LIBS
                   paimon_shared
                   SHARED_LINK_FLAGS
                   ${PAIMON_VERSION_SCRIPT_FLAGS})

    if(PAIMON_BUILD_TESTS)
        add_paimon_test(nimble_format_test
                        SOURCES
                        nimble_encoding_test.cpp
                        nimble_file_format_test.cpp
                        STATIC_LINK_LIBS
                        paimon_shared
                        test_utils_static
                        ${PAIMON_NIMBLE_FILE_FORMAT_STATIC_LINK_LIBS}
                        ${PAIMON_LOCAL_FILE_SYSTEM_STATIC_LINK_LIBS}
                        ${GTEST_LINK_TOOLCHAIN})
    endif()
endif()
