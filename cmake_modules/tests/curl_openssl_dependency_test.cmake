# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Regression tests for FindPackageUtils::paimon_get_target_location,
# FindCURLAlt, and FindOpenSSLAlt. Runs in script mode plus isolated CMake
# configure probes via:
#
#   cmake -P cmake_modules/tests/curl_openssl_dependency_test.cmake

set(REPO_ROOT "${CMAKE_CURRENT_LIST_DIR}/../..")
get_filename_component(REPO_ROOT "${REPO_ROOT}" ABSOLUTE)

set(TEST_ROOT "${CMAKE_CURRENT_BINARY_DIR}/paimon_curl_openssl_dependency_test_tmp")
file(REMOVE_RECURSE "${TEST_ROOT}")
file(MAKE_DIRECTORY "${TEST_ROOT}")

set(FAILURES 0)
set(CHECKS 0)

function(run_probe PROBE_NAME PROBE_CMAKE_CODE)
    set(_src "${TEST_ROOT}/${PROBE_NAME}/src")
    set(_bld "${TEST_ROOT}/${PROBE_NAME}/build")
    file(MAKE_DIRECTORY "${_src}")
    file(WRITE "${_src}/CMakeLists.txt" "${PROBE_CMAKE_CODE}")

    execute_process(COMMAND "${CMAKE_COMMAND}" -S "${_src}" -B "${_bld}" ${ARGN}
                    RESULT_VARIABLE _rc
                    OUTPUT_VARIABLE _out
                    ERROR_VARIABLE _err)

    math(EXPR _next_checks "${CHECKS} + 1")
    set(CHECKS
        "${_next_checks}"
        PARENT_SCOPE)
    if(NOT _rc EQUAL 0)
        math(EXPR _next_failures "${FAILURES} + 1")
        set(FAILURES
            "${_next_failures}"
            PARENT_SCOPE)
        message(SEND_ERROR "${PROBE_NAME} failed (rc=${_rc}):\nSTDOUT:\n${_out}\nSTDERR:\n${_err}"
        )
    endif()
endfunction()

# Probe 1: paimon_get_target_location honors active build type,
# MAP_IMPORTED_CONFIG_<CFG>, ALIAS targets, and INTERFACE_LIBRARY targets.
run_probe("target_location_multiconfig"
          "cmake_minimum_required(VERSION 3.26)
project(probe_loc LANGUAGES NONE)
list(PREPEND CMAKE_MODULE_PATH \"${REPO_ROOT}/cmake_modules\")
include(FindPackageUtils)

add_library(mock_lib UNKNOWN IMPORTED)
set_target_properties(mock_lib PROPERTIES
    IMPORTED_CONFIGURATIONS \"RELEASE;DEBUG;CUSTOM\"
    IMPORTED_LOCATION_RELEASE \"/opt/lib/libmock.a\"
    IMPORTED_LOCATION_DEBUG \"/opt/lib/libmock.so\"
    IMPORTED_LOCATION_CUSTOM \"/opt/lib/libmock-custom.a\"
    MAP_IMPORTED_CONFIG_RELWITHDEBINFO \"CUSTOM\")
add_library(mock_alias ALIAS mock_lib)
add_library(mock_iface INTERFACE IMPORTED)

paimon_get_target_location(_loc_debug mock_alias CONFIG Debug)
if(NOT _loc_debug STREQUAL \"/opt/lib/libmock.so\")
    message(FATAL_ERROR \"Expected Debug location /opt/lib/libmock.so, got '\${_loc_debug}'\")
endif()

paimon_get_target_location(_loc_release mock_alias CONFIG Release)
if(NOT _loc_release STREQUAL \"/opt/lib/libmock.a\")
    message(FATAL_ERROR \"Expected Release location /opt/lib/libmock.a, got '\${_loc_release}'\")
endif()

paimon_get_target_location(_loc_mapped mock_alias CONFIG RelWithDebInfo)
if(NOT _loc_mapped STREQUAL \"/opt/lib/libmock-custom.a\")
    message(FATAL_ERROR \"Expected mapped RelWithDebInfo location /opt/lib/libmock-custom.a, got '\${_loc_mapped}'\")
endif()

paimon_get_target_location(_loc_iface mock_iface CONFIG Release)
if(NOT _loc_iface STREQUAL \"\")
    message(FATAL_ERROR \"Expected empty location for INTERFACE_LIBRARY, got '\${_loc_iface}'\")
endif()
")

# Shared fixture: mock upstream curl Config package exporting both shared and
# static targets with CURL::libcurl aliased to the shared variant, and carrying
# transitive static dependencies (e.g. mock_psl, mock_nghttp2).
set(DUAL_CURL_PREFIX "${TEST_ROOT}/dual_curl_prefix")
file(MAKE_DIRECTORY "${DUAL_CURL_PREFIX}/include/curl")
file(MAKE_DIRECTORY "${DUAL_CURL_PREFIX}/lib/cmake/CURL")
file(WRITE "${DUAL_CURL_PREFIX}/include/curl/curl.h" "/* mock curl.h */\n")
file(WRITE "${DUAL_CURL_PREFIX}/lib/libcurl.a" "mock static")
file(WRITE "${DUAL_CURL_PREFIX}/lib/libcurl.so" "mock shared")
file(WRITE "${DUAL_CURL_PREFIX}/lib/cmake/CURL/CURLConfig.cmake"
     "add_library(mock_psl INTERFACE IMPORTED)
add_library(mock_nghttp2 INTERFACE IMPORTED)
add_library(CURL::libcurl_shared SHARED IMPORTED)
set_target_properties(CURL::libcurl_shared PROPERTIES
    IMPORTED_LOCATION \"${DUAL_CURL_PREFIX}/lib/libcurl.so\"
    INTERFACE_INCLUDE_DIRECTORIES \"${DUAL_CURL_PREFIX}/include\")
add_library(CURL::libcurl_static STATIC IMPORTED)
set_target_properties(CURL::libcurl_static PROPERTIES
    IMPORTED_LOCATION \"${DUAL_CURL_PREFIX}/lib/libcurl.a\"
    INTERFACE_INCLUDE_DIRECTORIES \"${DUAL_CURL_PREFIX}/include\"
    INTERFACE_COMPILE_DEFINITIONS \"CURL_STATICLIB\"
    INTERFACE_LINK_LIBRARIES \"mock_psl;mock_nghttp2\")
add_library(CURL::libcurl ALIAS CURL::libcurl_shared)
set(CURL_FOUND TRUE)
")

# Probe 2: Dual-variant curl Config package selects CURL::libcurl_static when
# PAIMON_DEPENDENCY_USE_SHARED=OFF and preserves its full static link interface.
run_probe("find_curl_dual_prefers_static"
          "cmake_minimum_required(VERSION 3.26)
project(probe_curl_static LANGUAGES NONE)
list(PREPEND CMAKE_MODULE_PATH \"${REPO_ROOT}/cmake_modules\")
set(PAIMON_DEPENDENCY_USE_SHARED OFF)
set(CURL_ROOT \"${DUAL_CURL_PREFIX}\")
find_package(CURLAlt REQUIRED MODULE)
if(NOT PAIMON_CURL_LIBRARY STREQUAL \"${DUAL_CURL_PREFIX}/lib/libcurl.a\")
    message(FATAL_ERROR \"Expected static libcurl.a, got '\${PAIMON_CURL_LIBRARY}'\")
endif()
get_target_property(_links paimon_curl INTERFACE_LINK_LIBRARIES)
if(NOT _links MATCHES \"CURL::libcurl_static\")
    message(FATAL_ERROR \"Expected paimon_curl to link CURL::libcurl_static, got '\${_links}'\")
endif()
get_target_property(_static_links CURL::libcurl_static INTERFACE_LINK_LIBRARIES)
if(NOT _static_links MATCHES \"mock_psl\" OR NOT _static_links MATCHES \"mock_nghttp2\")
    message(FATAL_ERROR \"Expected transitive static links preserved, got '\${_static_links}'\")
endif()
")

# Probe 3: Dual-variant curl Config package selects CURL::libcurl_shared when
# PAIMON_DEPENDENCY_USE_SHARED=ON.
run_probe("find_curl_dual_prefers_shared"
          "cmake_minimum_required(VERSION 3.26)
project(probe_curl_shared LANGUAGES NONE)
list(PREPEND CMAKE_MODULE_PATH \"${REPO_ROOT}/cmake_modules\")
set(PAIMON_DEPENDENCY_USE_SHARED ON)
set(CURL_ROOT \"${DUAL_CURL_PREFIX}\")
find_package(CURLAlt REQUIRED MODULE)
if(NOT PAIMON_CURL_LIBRARY STREQUAL \"${DUAL_CURL_PREFIX}/lib/libcurl.so\")
    message(FATAL_ERROR \"Expected shared libcurl.so, got '\${PAIMON_CURL_LIBRARY}'\")
endif()
get_target_property(_links paimon_curl INTERFACE_LINK_LIBRARIES)
if(NOT _links MATCHES \"CURL::libcurl_shared\")
    message(FATAL_ERROR \"Expected paimon_curl to link CURL::libcurl_shared, got '\${_links}'\")
endif()
")

# Probe 4: Static-only curl Config package where CURL::libcurl is an ALIAS of
# CURL::libcurl_static must succeed without mutating the ALIAS target.
set(ALIAS_CURL_PREFIX "${TEST_ROOT}/alias_curl_prefix")
file(MAKE_DIRECTORY "${ALIAS_CURL_PREFIX}/include/curl")
file(MAKE_DIRECTORY "${ALIAS_CURL_PREFIX}/lib/cmake/CURL")
file(WRITE "${ALIAS_CURL_PREFIX}/include/curl/curl.h" "/* mock curl.h */\n")
file(WRITE "${ALIAS_CURL_PREFIX}/lib/libcurl.a" "mock static")
file(WRITE "${ALIAS_CURL_PREFIX}/lib/cmake/CURL/CURLConfig.cmake"
     "add_library(CURL::libcurl_static STATIC IMPORTED)
set_target_properties(CURL::libcurl_static PROPERTIES
    IMPORTED_LOCATION \"${ALIAS_CURL_PREFIX}/lib/libcurl.a\"
    INTERFACE_INCLUDE_DIRECTORIES \"${ALIAS_CURL_PREFIX}/include\"
    INTERFACE_COMPILE_DEFINITIONS \"CURL_STATICLIB\")
add_library(CURL::libcurl ALIAS CURL::libcurl_static)
set(CURL_FOUND TRUE)
")

run_probe("find_curl_alias_no_mutation"
          "cmake_minimum_required(VERSION 3.26)
project(probe_curl_alias LANGUAGES NONE)
list(PREPEND CMAKE_MODULE_PATH \"${REPO_ROOT}/cmake_modules\")
set(PAIMON_DEPENDENCY_USE_SHARED OFF)
set(CURL_ROOT \"${ALIAS_CURL_PREFIX}\")
find_package(CURLAlt REQUIRED MODULE)
if(NOT TARGET paimon_curl)
    message(FATAL_ERROR \"Expected paimon_curl target\")
endif()
if(NOT PAIMON_CURL_LIBRARY STREQUAL \"${ALIAS_CURL_PREFIX}/lib/libcurl.a\")
    message(FATAL_ERROR \"Expected static libcurl.a, got '\${PAIMON_CURL_LIBRARY}'\")
endif()
")

# Probe 5: Prefix-based OpenSSL discovery via OpenSSL_ROOT finds headers and
# libraries without falling back to host system paths.
set(MOCK_OPENSSL_PREFIX "${TEST_ROOT}/mock_openssl_prefix")
file(MAKE_DIRECTORY "${MOCK_OPENSSL_PREFIX}/include/openssl")
file(MAKE_DIRECTORY "${MOCK_OPENSSL_PREFIX}/lib")
file(WRITE "${MOCK_OPENSSL_PREFIX}/include/openssl/ssl.h" "/* mock ssl.h */\n")
file(WRITE "${MOCK_OPENSSL_PREFIX}/lib/libssl.a" "mock libssl")
file(WRITE "${MOCK_OPENSSL_PREFIX}/lib/libcrypto.a" "mock libcrypto")

run_probe("find_openssl_custom_root"
          "cmake_minimum_required(VERSION 3.26)
project(probe_openssl LANGUAGES C)
list(PREPEND CMAKE_MODULE_PATH \"${REPO_ROOT}/cmake_modules\")
set(PAIMON_DEPENDENCY_USE_SHARED OFF)
set(OpenSSL_ROOT \"${MOCK_OPENSSL_PREFIX}\")
find_package(OpenSSLAlt REQUIRED MODULE)
if(NOT TARGET paimon_openssl_ssl OR NOT TARGET paimon_openssl_crypto)
    message(FATAL_ERROR \"Expected paimon_openssl_ssl and paimon_openssl_crypto targets\")
endif()
if(NOT PAIMON_OPENSSL_SSL_LIBRARY STREQUAL \"${MOCK_OPENSSL_PREFIX}/lib/libssl.a\")
    message(FATAL_ERROR \"Expected libssl.a, got '\${PAIMON_OPENSSL_SSL_LIBRARY}'\")
endif()
if(NOT PAIMON_OPENSSL_CRYPTO_LIBRARY STREQUAL \"${MOCK_OPENSSL_PREFIX}/lib/libcrypto.a\")
    message(FATAL_ERROR \"Expected libcrypto.a, got '\${PAIMON_OPENSSL_CRYPTO_LIBRARY}'\")
endif()
")

file(REMOVE_RECURSE "${TEST_ROOT}")

if(FAILURES GREATER 0)
    message(FATAL_ERROR "${FAILURES} of ${CHECKS} checks failed")
endif()
message(STATUS "All ${CHECKS} curl/OpenSSL dependency checks passed.")
