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

set(_PAIMON_OPENSSL_ROOTS ${OpenSSL_ROOT} ${OPENSSL_ROOT_DIR} ${PAIMON_PACKAGE_PREFIX})
list(REMOVE_ITEM _PAIMON_OPENSSL_ROOTS "")
if(_PAIMON_OPENSSL_ROOTS)
    set(_PAIMON_OPENSSL_FIND_ARGS HINTS ${_PAIMON_OPENSSL_ROOTS} NO_DEFAULT_PATH)
endif()

include(FindPackageUtils)

function(_paimon_openssl_target_location OUT_VAR TARGET_NAME)
    set(_location "")
    if(TARGET "${TARGET_NAME}")
        set(_resolved "${TARGET_NAME}")
        get_target_property(_aliased "${_resolved}" ALIASED_TARGET)
        while(_aliased AND NOT _aliased MATCHES "-NOTFOUND$")
            set(_resolved "${_aliased}")
            get_target_property(_aliased "${_resolved}" ALIASED_TARGET)
        endwhile()
        get_target_property(_type "${_resolved}" TYPE)
        if(NOT _type STREQUAL "INTERFACE_LIBRARY")
            string(TOUPPER "${CMAKE_BUILD_TYPE}" _cfg)
            set(_props)
            if(_cfg)
                get_target_property(_mapped "${_resolved}" "MAP_IMPORTED_CONFIG_${_cfg}")
                if(_mapped AND NOT _mapped MATCHES "-NOTFOUND$")
                    foreach(_m IN LISTS _mapped)
                        string(TOUPPER "${_m}" _m_upper)
                        if(_m_upper)
                            list(APPEND _props "IMPORTED_LOCATION_${_m_upper}")
                        endif()
                    endforeach()
                endif()
                list(APPEND _props "IMPORTED_LOCATION_${_cfg}")
            endif()
            list(APPEND
                 _props
                 IMPORTED_LOCATION
                 IMPORTED_LOCATION_NOCONFIG
                 IMPORTED_LOCATION_RELEASE
                 IMPORTED_LOCATION_RELWITHDEBINFO
                 IMPORTED_LOCATION_MINSIZEREL
                 IMPORTED_LOCATION_DEBUG)
            list(REMOVE_DUPLICATES _props)
            foreach(_prop IN LISTS _props)
                get_target_property(_cand "${_resolved}" "${_prop}")
                if(_cand AND NOT _cand MATCHES "-NOTFOUND$")
                    set(_location "${_cand}")
                    break()
                endif()
            endforeach()
        endif()
    endif()
    set(${OUT_VAR}
        "${_location}"
        PARENT_SCOPE)
endfunction()

if(NOT _PAIMON_OPENSSL_ROOTS)
    find_package(OpenSSL 1.1.0 QUIET)
endif()

if(NOT _PAIMON_OPENSSL_ROOTS
   AND TARGET OpenSSL::SSL
   AND TARGET OpenSSL::Crypto)
    paimon_find_target_headers(PAIMON_OPENSSL_INCLUDE_DIR
                               OpenSSL::Crypto
                               NAMES
                               openssl/ssl.h
                               HINTS
                               ${OPENSSL_INCLUDE_DIR})
    if(NOT PAIMON_OPENSSL_INCLUDE_DIR AND OPENSSL_INCLUDE_DIR)
        set(PAIMON_OPENSSL_INCLUDE_DIR "${OPENSSL_INCLUDE_DIR}")
    endif()

    _paimon_openssl_target_location(PAIMON_OPENSSL_SSL_LIBRARY OpenSSL::SSL)
    if(NOT PAIMON_OPENSSL_SSL_LIBRARY AND OPENSSL_SSL_LIBRARY)
        set(PAIMON_OPENSSL_SSL_LIBRARY "${OPENSSL_SSL_LIBRARY}")
    endif()

    _paimon_openssl_target_location(PAIMON_OPENSSL_CRYPTO_LIBRARY OpenSSL::Crypto)
    if(NOT PAIMON_OPENSSL_CRYPTO_LIBRARY AND OPENSSL_CRYPTO_LIBRARY)
        set(PAIMON_OPENSSL_CRYPTO_LIBRARY "${OPENSSL_CRYPTO_LIBRARY}")
    endif()

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(
        OpenSSLAlt REQUIRED_VARS PAIMON_OPENSSL_INCLUDE_DIR PAIMON_OPENSSL_SSL_LIBRARY
                                 PAIMON_OPENSSL_CRYPTO_LIBRARY)

    if(OpenSSLAlt_FOUND)
        set(OPENSSL_INCLUDE_DIR "${PAIMON_OPENSSL_INCLUDE_DIR}")
        set(OPENSSL_SSL_LIBRARY "${PAIMON_OPENSSL_SSL_LIBRARY}")
        set(OPENSSL_CRYPTO_LIBRARY "${PAIMON_OPENSSL_CRYPTO_LIBRARY}")
        if(NOT TARGET paimon_openssl_crypto)
            add_library(paimon_openssl_crypto INTERFACE IMPORTED GLOBAL)
            set_target_properties(paimon_openssl_crypto
                                  PROPERTIES INTERFACE_INCLUDE_DIRECTORIES
                                             "${PAIMON_OPENSSL_INCLUDE_DIR}")
            target_link_libraries(paimon_openssl_crypto INTERFACE OpenSSL::Crypto)
        endif()
        if(NOT TARGET paimon_openssl_ssl)
            add_library(paimon_openssl_ssl INTERFACE IMPORTED GLOBAL)
            set_target_properties(paimon_openssl_ssl
                                  PROPERTIES INTERFACE_INCLUDE_DIRECTORIES
                                             "${PAIMON_OPENSSL_INCLUDE_DIR}")
            target_link_libraries(paimon_openssl_ssl INTERFACE OpenSSL::SSL)
        endif()
    endif()
else()
    find_path(PAIMON_OPENSSL_INCLUDE_DIR
              NAMES openssl/ssl.h ${_PAIMON_OPENSSL_FIND_ARGS}
              PATH_SUFFIXES include)
    set(_PAIMON_SSL_LIB_NAMES ssl libssl)
    set(_PAIMON_CRYPTO_LIB_NAMES crypto libcrypto)
    if(NOT PAIMON_DEPENDENCY_USE_SHARED AND UNIX)
        list(PREPEND _PAIMON_SSL_LIB_NAMES
             "${CMAKE_STATIC_LIBRARY_PREFIX}ssl${CMAKE_STATIC_LIBRARY_SUFFIX}")
        list(PREPEND _PAIMON_CRYPTO_LIB_NAMES
             "${CMAKE_STATIC_LIBRARY_PREFIX}crypto${CMAKE_STATIC_LIBRARY_SUFFIX}")
    endif()
    find_library(PAIMON_OPENSSL_SSL_LIBRARY
                 NAMES ${_PAIMON_SSL_LIB_NAMES} ${_PAIMON_OPENSSL_FIND_ARGS}
                 PATH_SUFFIXES lib lib64)
    find_library(PAIMON_OPENSSL_CRYPTO_LIBRARY
                 NAMES ${_PAIMON_CRYPTO_LIB_NAMES} ${_PAIMON_OPENSSL_FIND_ARGS}
                 PATH_SUFFIXES lib lib64)

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(
        OpenSSLAlt REQUIRED_VARS PAIMON_OPENSSL_INCLUDE_DIR PAIMON_OPENSSL_SSL_LIBRARY
                                 PAIMON_OPENSSL_CRYPTO_LIBRARY)

    if(OpenSSLAlt_FOUND)
        find_package(Threads REQUIRED)
        set(OPENSSL_INCLUDE_DIR "${PAIMON_OPENSSL_INCLUDE_DIR}")
        set(OPENSSL_SSL_LIBRARY "${PAIMON_OPENSSL_SSL_LIBRARY}")
        set(OPENSSL_CRYPTO_LIBRARY "${PAIMON_OPENSSL_CRYPTO_LIBRARY}")
        if(_PAIMON_OPENSSL_ROOTS)
            list(GET _PAIMON_OPENSSL_ROOTS 0 PAIMON_OPENSSL_ROOT_DIR)
        endif()
        if(NOT TARGET paimon_openssl_crypto)
            add_library(paimon_openssl_crypto UNKNOWN IMPORTED GLOBAL)
            set_target_properties(paimon_openssl_crypto
                                  PROPERTIES IMPORTED_LOCATION
                                             "${PAIMON_OPENSSL_CRYPTO_LIBRARY}"
                                             INTERFACE_INCLUDE_DIRECTORIES
                                             "${PAIMON_OPENSSL_INCLUDE_DIR}")
            target_link_libraries(paimon_openssl_crypto INTERFACE Threads::Threads
                                                                  ${CMAKE_DL_LIBS})
        endif()
        if(NOT TARGET paimon_openssl_ssl)
            add_library(paimon_openssl_ssl UNKNOWN IMPORTED GLOBAL)
            set_target_properties(paimon_openssl_ssl
                                  PROPERTIES IMPORTED_LOCATION
                                             "${PAIMON_OPENSSL_SSL_LIBRARY}"
                                             INTERFACE_INCLUDE_DIRECTORIES
                                             "${PAIMON_OPENSSL_INCLUDE_DIR}")
            target_link_libraries(paimon_openssl_ssl INTERFACE paimon_openssl_crypto)
        endif()
    endif()
    unset(_PAIMON_SSL_LIB_NAMES)
    unset(_PAIMON_CRYPTO_LIB_NAMES)
endif()

unset(_PAIMON_OPENSSL_FIND_ARGS)
unset(_PAIMON_OPENSSL_ROOTS)
