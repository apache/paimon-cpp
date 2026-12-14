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
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

if(NOT PAIMON_BUILD_BENCHMARKS AND NOT PAIMON_BUILD_TESTS)
    return()
endif()

find_package(Threads REQUIRED)

set(PAIMON_BENCHMARK_STATIC_LINK_LIBS
    paimon_shared ${PAIMON_LOCAL_FILE_SYSTEM_SHARED_LINK_LIBS}
    ${PAIMON_PARQUET_FILE_FORMAT_STATIC_LINK_LIBS}
    ${PAIMON_BLOB_FILE_FORMAT_STATIC_LINK_LIBS})

if(PAIMON_ENABLE_ORC)
    list(APPEND PAIMON_BENCHMARK_STATIC_LINK_LIBS
         ${PAIMON_ORC_FILE_FORMAT_STATIC_LINK_LIBS})
endif()

if(PAIMON_ENABLE_AVRO)
    list(APPEND PAIMON_BENCHMARK_STATIC_LINK_LIBS
         ${PAIMON_AVRO_FILE_FORMAT_STATIC_LINK_LIBS})
endif()

set(PAIMON_BENCHMARK_PLATFORM_LINK_LIBS)
if(UNIX AND NOT APPLE)
    find_library(PAIMON_BENCHMARK_RT_LIBRARY rt)
    if(PAIMON_BENCHMARK_RT_LIBRARY)
        list(APPEND PAIMON_BENCHMARK_PLATFORM_LINK_LIBS ${PAIMON_BENCHMARK_RT_LIBRARY})
    endif()
endif()

# Formats only the table-level benchmark reaches through file.format. The format benchmarks link
# their own plugin, which must not be linked twice.
set(PAIMON_READ_WRITE_BENCHMARK_FORMAT_LIBS)
if(PAIMON_ENABLE_NIMBLE)
    list(APPEND PAIMON_READ_WRITE_BENCHMARK_FORMAT_LIBS
         ${PAIMON_NIMBLE_FILE_FORMAT_STATIC_LINK_LIBS})
endif()

if(PAIMON_BUILD_BENCHMARKS)
    if(PAIMON_ENABLE_ORC)
        add_paimon_benchmark(sequential_reader_benchmark
                             SOURCES
                             sequential_reader_benchmark.cpp
                             STATIC_LINK_LIBS
                             arrow
                             parquet
                             paimon_static
                             ${PAIMON_LOCAL_FILE_SYSTEM_STATIC_LINK_LIBS}
                             ${PAIMON_PARQUET_FILE_FORMAT_STATIC_LINK_LIBS}
                             ${PAIMON_BLOB_FILE_FORMAT_STATIC_LINK_LIBS}
                             ${PAIMON_ORC_FILE_FORMAT_STATIC_LINK_LIBS}
                             ${PAIMON_AVRO_FILE_FORMAT_STATIC_LINK_LIBS}
                             test_utils_static
                             Threads::Threads
                             ${PAIMON_BENCHMARK_PLATFORM_LINK_LIBS}
                             ${PAIMON_BENCHMARK_LINK_TOOLCHAIN})
    endif()

    add_paimon_benchmark(read_write_benchmark
                         SOURCES
                         benchmark_helpers.cpp
                         benchmark_suite.cpp
                         benchmark_case_write.cpp
                         benchmark_case_read.cpp
                         benchmark_case_pk_write.cpp
                         benchmark_case_mor_read.cpp
                         read_write_benchmark.cpp
                         STATIC_LINK_LIBS
                         arrow
                         parquet
                         ${PAIMON_BENCHMARK_STATIC_LINK_LIBS}
                         ${PAIMON_READ_WRITE_BENCHMARK_FORMAT_LIBS}
                         test_utils_static
                         Threads::Threads
                         ${PAIMON_BENCHMARK_PLATFORM_LINK_LIBS}
                         ${PAIMON_BENCHMARK_LINK_TOOLCHAIN}
                         EXTRA_INCLUDES
                         ${CMAKE_SOURCE_DIR})

    if(PAIMON_BUILD_TESTS)
        # A table file format this build lacks fails the run with exit code 1 and names the
        # format, rather than skipping every case and exiting 0. No source file is needed: the
        # format is checked first.
        add_test(NAME paimon-read-write-benchmark-unsupported-format
                 COMMAND sh -c
                         "out=$(\"$0\" --paimon_option=file.format:unsupported --benchmark_filter=BM_Write 2>&1); code=$?; printf '%s\\n' \"$out\"; test \"$code\" -eq 1 && printf '%s\\n' \"$out\" | grep -q 'file format is not supported in this build: unsupported'"
                         $<TARGET_FILE:paimon-read-write-benchmark>)
        set_property(TEST paimon-read-write-benchmark-unsupported-format
                     APPEND
                     PROPERTY LABELS "benchmark;paimon-benchmarks")
    endif()

    add_paimon_benchmark(parquet_format_benchmark
                         SOURCES
                         parquet_format_benchmark.cpp
                         STATIC_LINK_LIBS
                         arrow
                         parquet
                         ${PAIMON_BENCHMARK_STATIC_LINK_LIBS}
                         test_utils_static
                         Threads::Threads
                         ${PAIMON_BENCHMARK_PLATFORM_LINK_LIBS}
                         ${PAIMON_BENCHMARK_LINK_TOOLCHAIN}
                         EXTRA_INCLUDES
                         ${CMAKE_SOURCE_DIR})

    if(PAIMON_ENABLE_NIMBLE)
        add_paimon_benchmark(nimble_format_benchmark
                             SOURCES
                             nimble_format_benchmark.cpp
                             STATIC_LINK_LIBS
                             arrow
                             ${PAIMON_BENCHMARK_STATIC_LINK_LIBS}
                             ${PAIMON_NIMBLE_FILE_FORMAT_STATIC_LINK_LIBS}
                             test_utils_static
                             Threads::Threads
                             ${PAIMON_BENCHMARK_PLATFORM_LINK_LIBS}
                             ${PAIMON_BENCHMARK_LINK_TOOLCHAIN}
                             EXTRA_INCLUDES
                             ${CMAKE_SOURCE_DIR})
    endif()
endif()

if(PAIMON_BUILD_TESTS)
    add_paimon_test(cli_option_parsing_test
                    SOURCES
                    cli_option_parsing_test.cpp
                    EXTRA_INCLUDES
                    ${CMAKE_SOURCE_DIR}
                    STATIC_LINK_LIBS
                    paimon_shared
                    ${GTEST_LINK_TOOLCHAIN})

    # Guards the format-layer assumptions parquet_format_benchmark.cpp is built on. Links the same
    # libraries as the benchmark itself: CoreOptions resolves manifest.format, whose default is avro,
    # so a binary that builds CoreOptions needs every enabled format factory registered.
    add_paimon_test(parquet_format_benchmark_test
                    SOURCES
                    parquet_format_benchmark_test.cpp
                    EXTRA_INCLUDES
                    ${CMAKE_SOURCE_DIR}
                    STATIC_LINK_LIBS
                    arrow
                    parquet
                    ${PAIMON_BENCHMARK_STATIC_LINK_LIBS}
                    test_utils_static
                    ${GTEST_LINK_TOOLCHAIN})

    if(PAIMON_ENABLE_NIMBLE)
        # Guards the format-layer assumptions nimble_format_benchmark.cpp is built on, linking the
        # same libraries as the benchmark itself.
        add_paimon_test(nimble_format_benchmark_test
                        SOURCES
                        nimble_format_benchmark_test.cpp
                        EXTRA_INCLUDES
                        ${CMAKE_SOURCE_DIR}
                        STATIC_LINK_LIBS
                        arrow
                        ${PAIMON_BENCHMARK_STATIC_LINK_LIBS}
                        ${PAIMON_NIMBLE_FILE_FORMAT_STATIC_LINK_LIBS}
                        test_utils_static
                        ${GTEST_LINK_TOOLCHAIN})
    endif()
endif()
