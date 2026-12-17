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

# Regression tests for cmake_modules/StaticCurlOpenSSL.cmake. No toolchain is
# needed, so this runs anywhere CMake does:
#
#   cmake -P cmake_modules/tests/static_curl_openssl_test.cmake

include("${CMAKE_CURRENT_LIST_DIR}/../StaticCurlOpenSSL.cmake")

set(FAILURES 0)
set(CHECKS 0)

macro(expect_ok
      case_name
      curl_lib
      ssl_lib
      crypto_lib)
    paimon_validate_static_curl_openssl_libs("${curl_lib}" "${ssl_lib}" "${crypto_lib}"
                                             _err)
    math(EXPR CHECKS "${CHECKS} + 1")
    if(_err)
        math(EXPR FAILURES "${FAILURES} + 1")
        message(SEND_ERROR "${case_name}: expected success, got error '${_err}'")
    endif()
endmacro()

macro(expect_err
      case_name
      curl_lib
      ssl_lib
      crypto_lib
      expected_substr)
    paimon_validate_static_curl_openssl_libs("${curl_lib}" "${ssl_lib}" "${crypto_lib}"
                                             _err)
    math(EXPR CHECKS "${CHECKS} + 1")
    if(NOT _err)
        math(EXPR FAILURES "${FAILURES} + 1")
        message(SEND_ERROR "${case_name}: expected error containing '${expected_substr}', "
                           "got success")
    else()
        string(FIND "${_err}" "${expected_substr}" _pos)
        if(_pos EQUAL -1)
            math(EXPR FAILURES "${FAILURES} + 1")
            message(SEND_ERROR "${case_name}: expected error containing "
                               "'${expected_substr}', got '${_err}'")
        endif()
    endif()
endmacro()

expect_ok("linux static archives" "/opt/curl/lib/libcurl.a"
          "/usr/lib/x86_64-linux-gnu/libssl.a" "/usr/lib/x86_64-linux-gnu/libcrypto.a")

expect_err("empty curl library"
           ""
           "/usr/lib/libssl.a"
           "/usr/lib/libcrypto.a"
           "CURL_LIBRARY is empty")

expect_err("shared libcurl.so"
           "/usr/lib/x86_64-linux-gnu/libcurl.so"
           "/usr/lib/x86_64-linux-gnu/libssl.a"
           "/usr/lib/x86_64-linux-gnu/libcrypto.a"
           "static libcurl archive")

expect_err("shared libcurl.so.4"
           "/usr/lib/x86_64-linux-gnu/libcurl.so.4"
           "/usr/lib/x86_64-linux-gnu/libssl.a"
           "/usr/lib/x86_64-linux-gnu/libcrypto.a"
           "static libcurl archive")

expect_err("shared libcurl.dylib"
           "/opt/homebrew/lib/libcurl.dylib"
           "/opt/lib/libssl.a"
           "/opt/lib/libcrypto.a"
           "static libcurl archive")

expect_err("shared libssl.so"
           "/opt/curl/lib/libcurl.a"
           "/usr/lib/x86_64-linux-gnu/libssl.so"
           "/usr/lib/x86_64-linux-gnu/libcrypto.a"
           "static OpenSSL SSL archive")

expect_err("shared libcrypto.so.3"
           "/opt/curl/lib/libcurl.a"
           "/usr/lib/x86_64-linux-gnu/libssl.a"
           "/usr/lib/x86_64-linux-gnu/libcrypto.so.3"
           "static OpenSSL Crypto archive")

if(FAILURES GREATER 0)
    message(FATAL_ERROR "${FAILURES} of ${CHECKS} checks failed")
endif()
message(STATUS "All ${CHECKS} StaticCurlOpenSSL checks passed.")
