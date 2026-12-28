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

include(FindPackageUtils)

# FindOpenSSL treats a root as a hint. Pin all three paths when the caller
# supplies a prefix so a partial installation cannot pick up host libraries.
set(_root "${OpenSSL_ROOT}")
if(NOT _root)
    set(_root "${OPENSSL_ROOT_DIR}")
endif()
if(NOT _root)
    set(_root "${PAIMON_PACKAGE_PREFIX}")
endif()

function(_paimon_find_openssl_in_prefix _root)
    set(_args
        PATHS
        "${_root}"
        NO_DEFAULT_PATH
        NO_CACHE
        REQUIRED)
    find_path(_paimon_ssl_include
              NAMES openssl/ssl.h ${_args}
              PATH_SUFFIXES include)
    set(OPENSSL_INCLUDE_DIR "${_paimon_ssl_include}")
    foreach(_lib ssl crypto)
        string(TOUPPER "${_lib}" _name)
        set(_names ${_lib} lib${_lib})
        if(OPENSSL_USE_STATIC_LIBS AND UNIX)
            list(PREPEND _names "lib${_lib}.a")
        endif()
        find_library(_paimon_ssl_file
                     NAMES ${_names} ${_args}
                     PATH_SUFFIXES lib lib64)
        set(OPENSSL_${_name}_LIBRARY "${_paimon_ssl_file}")
        unset(_paimon_ssl_file)
    endforeach()
    # FindOpenSSL calls pkg_check_modules even without a pkg-config executable.
    # Keep the command available while ignoring the host's openssl.pc.
    set(PKG_CONFIG_EXECUTABLE "")
    find_package(OpenSSL 1.1.0 MODULE REQUIRED COMPONENTS SSL Crypto)
    return(PROPAGATE OPENSSL_INCLUDE_DIR OPENSSL_SSL_LIBRARY OPENSSL_CRYPTO_LIBRARY)
endfunction()

if(_root)
    set(OPENSSL_ROOT_DIR "${_root}")
    _paimon_find_openssl_in_prefix("${_root}")
else()
    find_package(OpenSSL 1.1.0 REQUIRED COMPONENTS SSL Crypto)
endif()

paimon_find_target_headers(PAIMON_OPENSSL_INCLUDE_DIR
                           OpenSSL::Crypto
                           NAMES
                           openssl/ssl.h
                           HINTS
                           ${OPENSSL_INCLUDE_DIR})
include(FindPackageHandleStandardArgs)
find_package_handle_standard_args(OpenSSLAlt REQUIRED_VARS PAIMON_OPENSSL_INCLUDE_DIR)

if(OpenSSLAlt_FOUND)
    if(PAIMON_OPENSSL_INCLUDE_DIR MATCHES "^(.+)/include/?$")
        set(PAIMON_OPENSSL_ROOT_DIR "${CMAKE_MATCH_1}")
    endif()
    foreach(_component SSL Crypto)
        string(TOLOWER "${_component}" _name)
        set(_target paimon_openssl_${_name})
        if(NOT TARGET ${_target})
            add_library(${_target} INTERFACE IMPORTED GLOBAL)
            target_link_libraries(${_target} INTERFACE OpenSSL::${_component})
        endif()
    endforeach()
    set(PAIMON_OPENSSL_SSL_FILE_TARGET OpenSSL::SSL)
    set(PAIMON_OPENSSL_CRYPTO_FILE_TARGET OpenSSL::Crypto)
endif()
