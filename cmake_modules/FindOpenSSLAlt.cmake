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

unset(PAIMON_OPENSSL_INCLUDE_DIR CACHE)
unset(PAIMON_OPENSSL_SSL_LIBRARY CACHE)
unset(PAIMON_OPENSSL_CRYPTO_LIBRARY CACHE)
unset(PAIMON_OPENSSL_INCLUDE_DIR)
unset(PAIMON_OPENSSL_SSL_LIBRARY)
unset(PAIMON_OPENSSL_CRYPTO_LIBRARY)
unset(PAIMON_OPENSSL_SSL_FILE_TARGET)
unset(PAIMON_OPENSSL_CRYPTO_FILE_TARGET)
unset(PAIMON_OPENSSL_ROOT_DIR)
unset(PAIMON_OPENSSL_VERSION)

set(_PAIMON_OPENSSL_MIN_VERSION "1.1.0")
if(OpenSSLAlt_FIND_VERSION AND OpenSSLAlt_FIND_VERSION VERSION_GREATER
                               "${_PAIMON_OPENSSL_MIN_VERSION}")
    set(_PAIMON_OPENSSL_MIN_VERSION "${OpenSSLAlt_FIND_VERSION}")
endif()

set(_PAIMON_OPENSSL_ROOTS ${OpenSSL_ROOT} ${OPENSSL_ROOT_DIR} ${PAIMON_PACKAGE_PREFIX})
list(REMOVE_ITEM _PAIMON_OPENSSL_ROOTS "")
if(_PAIMON_OPENSSL_ROOTS)
    set(_PAIMON_OPENSSL_FIND_ARGS HINTS ${_PAIMON_OPENSSL_ROOTS} NO_DEFAULT_PATH)
endif()

# Invalidate FindOpenSSL cache entries when key discovery inputs change on reconfigure.
set(_PAIMON_OPENSSL_DISCOVERY_KEY
    "${OPENSSL_USE_STATIC_LIBS}|${OpenSSL_ROOT}|${OPENSSL_ROOT_DIR}|${OpenSSL_DIR}|${PAIMON_PACKAGE_PREFIX}"
)
if(DEFINED _PAIMON_OPENSSL_LAST_DISCOVERY_KEY
   AND NOT _PAIMON_OPENSSL_LAST_DISCOVERY_KEY STREQUAL "${_PAIMON_OPENSSL_DISCOVERY_KEY}")
    foreach(_var
            OPENSSL_INCLUDE_DIR
            OPENSSL_SSL_LIBRARY
            OPENSSL_CRYPTO_LIBRARY
            OPENSSL_LIBRARIES
            OPENSSL_CRYPTO_LIBRARIES
            OPENSSL_SSL_LIBRARIES
            OPENSSL_VERSION)
        unset(${_var} CACHE)
    endforeach()
    unset(_var)
endif()
set(_PAIMON_OPENSSL_LAST_DISCOVERY_KEY
    "${_PAIMON_OPENSSL_DISCOVERY_KEY}"
    CACHE INTERNAL "Last discovery inputs used by FindOpenSSLAlt")
unset(_PAIMON_OPENSSL_DISCOVERY_KEY)

include(FindPackageUtils)

function(_paimon_openssl_target_location OUT_LOC_VAR OUT_TARGET_VAR TARGET_NAME)
    set(_location "")
    set(_file_target "")
    if(TARGET "${TARGET_NAME}")
        set(_resolved "${TARGET_NAME}")
        get_target_property(_aliased "${_resolved}" ALIASED_TARGET)
        while(_aliased AND NOT _aliased MATCHES "-NOTFOUND$")
            set(_resolved "${_aliased}")
            get_target_property(_aliased "${_resolved}" ALIASED_TARGET)
        endwhile()
        get_target_property(_type "${_resolved}" TYPE)
        if(NOT _type STREQUAL "INTERFACE_LIBRARY")
            set(_file_target "${_resolved}")
            string(TOUPPER "${CMAKE_BUILD_TYPE}" _cfg)
            set(_props)
            if(_cfg)
                get_target_property(_mapped "${_resolved}" "MAP_IMPORTED_CONFIG_${_cfg}")
                if((NOT _mapped OR _mapped MATCHES "-NOTFOUND$")
                   AND DEFINED "CMAKE_MAP_IMPORTED_CONFIG_${_cfg}")
                    set(_mapped "${CMAKE_MAP_IMPORTED_CONFIG_${_cfg}}")
                endif()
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
            list(APPEND _props IMPORTED_LOCATION IMPORTED_LOCATION_NOCONFIG)
            get_target_property(_imported_cfgs "${_resolved}" IMPORTED_CONFIGURATIONS)
            if(_imported_cfgs AND NOT _imported_cfgs MATCHES "-NOTFOUND$")
                foreach(_ic IN LISTS _imported_cfgs)
                    string(TOUPPER "${_ic}" _ic_upper)
                    if(_ic_upper)
                        list(APPEND _props "IMPORTED_LOCATION_${_ic_upper}")
                    endif()
                endforeach()
            else()
                list(APPEND
                     _props
                     IMPORTED_LOCATION_RELEASE
                     IMPORTED_LOCATION_RELWITHDEBINFO
                     IMPORTED_LOCATION_MINSIZEREL
                     IMPORTED_LOCATION_DEBUG)
            endif()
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
    set(${OUT_LOC_VAR}
        "${_location}"
        PARENT_SCOPE)
    set(${OUT_TARGET_VAR}
        "${_file_target}"
        PARENT_SCOPE)
endfunction()

function(_paimon_openssl_extract_version OUT_VAR INCLUDE_DIR)
    set(_version "")
    set(_hdr "${INCLUDE_DIR}/openssl/opensslv.h")
    if(INCLUDE_DIR AND EXISTS "${_hdr}")
        file(READ "${_hdr}" _content)
        if(_content MATCHES "#[ \t]*define[ \t]+OPENSSL_VERSION_MAJOR[ \t]+([0-9]+)"
           AND _content MATCHES "#[ \t]*define[ \t]+OPENSSL_VERSION_MINOR[ \t]+([0-9]+)")
            string(REGEX MATCH "#[ \t]*define[ \t]+OPENSSL_VERSION_MAJOR[ \t]+([0-9]+)"
                         _m_maj "${_content}")
            set(_maj "${CMAKE_MATCH_1}")
            string(REGEX MATCH "#[ \t]*define[ \t]+OPENSSL_VERSION_MINOR[ \t]+([0-9]+)"
                         _m_min "${_content}")
            set(_min "${CMAKE_MATCH_1}")
            set(_pat "0")
            if(_content MATCHES "#[ \t]*define[ \t]+OPENSSL_VERSION_PATCH[ \t]+([0-9]+)")
                set(_pat "${CMAKE_MATCH_1}")
            endif()
            set(_version "${_maj}.${_min}.${_pat}")
        elseif(_content MATCHES
               "#[ \t]*define[ \t]+OPENSSL_VERSION_NUMBER[ \t]+(0[xX][0-9a-fA-F]+)")
            set(_hex "${CMAKE_MATCH_1}")
            math(EXPR _maj "(${_hex} >> 28) & 0xF")
            math(EXPR _min "(${_hex} >> 20) & 0xFF")
            math(EXPR _pat "(${_hex} >> 12) & 0xFF")
            set(_version "${_maj}.${_min}.${_pat}")
        endif()
    endif()
    set(${OUT_VAR}
        "${_version}"
        PARENT_SCOPE)
endfunction()

set(_PAIMON_OPENSSL_FROM_FIND_PACKAGE FALSE)
set(_PAIMON_OPENSSL_FAILURE_REASON "")

if(NOT _PAIMON_OPENSSL_ROOTS)
    find_package(OpenSSL ${_PAIMON_OPENSSL_MIN_VERSION} QUIET)
    if((OpenSSL_FOUND OR OPENSSL_FOUND)
       AND TARGET OpenSSL::SSL
       AND TARGET OpenSSL::Crypto)
        set(_PAIMON_OPENSSL_FROM_FIND_PACKAGE TRUE)
        paimon_find_target_headers(PAIMON_OPENSSL_INCLUDE_DIR
                                   OpenSSL::Crypto
                                   NAMES
                                   openssl/ssl.h
                                   HINTS
                                   ${OPENSSL_INCLUDE_DIR})
        if(NOT PAIMON_OPENSSL_INCLUDE_DIR AND OPENSSL_INCLUDE_DIR)
            set(PAIMON_OPENSSL_INCLUDE_DIR "${OPENSSL_INCLUDE_DIR}")
        endif()
        _paimon_openssl_target_location(PAIMON_OPENSSL_SSL_LIBRARY
                                        PAIMON_OPENSSL_SSL_FILE_TARGET OpenSSL::SSL)
        if(NOT PAIMON_OPENSSL_SSL_LIBRARY AND OPENSSL_SSL_LIBRARY)
            set(PAIMON_OPENSSL_SSL_LIBRARY "${OPENSSL_SSL_LIBRARY}")
        endif()
        _paimon_openssl_target_location(PAIMON_OPENSSL_CRYPTO_LIBRARY
                                        PAIMON_OPENSSL_CRYPTO_FILE_TARGET OpenSSL::Crypto)
        if(NOT PAIMON_OPENSSL_CRYPTO_LIBRARY AND OPENSSL_CRYPTO_LIBRARY)
            set(PAIMON_OPENSSL_CRYPTO_LIBRARY "${OPENSSL_CRYPTO_LIBRARY}")
        endif()
    endif()
else()
    find_path(PAIMON_OPENSSL_INCLUDE_DIR
              NAMES openssl/ssl.h ${_PAIMON_OPENSSL_FIND_ARGS}
              PATH_SUFFIXES include NO_CACHE)
    set(_PAIMON_SSL_LIB_NAMES ssl libssl)
    set(_PAIMON_CRYPTO_LIB_NAMES crypto libcrypto)
    if(OPENSSL_USE_STATIC_LIBS AND UNIX)
        list(PREPEND _PAIMON_SSL_LIB_NAMES
             "${CMAKE_STATIC_LIBRARY_PREFIX}ssl${CMAKE_STATIC_LIBRARY_SUFFIX}")
        list(PREPEND _PAIMON_CRYPTO_LIB_NAMES
             "${CMAKE_STATIC_LIBRARY_PREFIX}crypto${CMAKE_STATIC_LIBRARY_SUFFIX}")
    endif()
    find_library(PAIMON_OPENSSL_SSL_LIBRARY
                 NAMES ${_PAIMON_SSL_LIB_NAMES} ${_PAIMON_OPENSSL_FIND_ARGS}
                 PATH_SUFFIXES lib lib64 NO_CACHE)
    find_library(PAIMON_OPENSSL_CRYPTO_LIBRARY
                 NAMES ${_PAIMON_CRYPTO_LIB_NAMES} ${_PAIMON_OPENSSL_FIND_ARGS}
                 PATH_SUFFIXES lib lib64 NO_CACHE)
    unset(_PAIMON_SSL_LIB_NAMES)
    unset(_PAIMON_CRYPTO_LIB_NAMES)
endif()

if(PAIMON_OPENSSL_INCLUDE_DIR)
    _paimon_openssl_extract_version(PAIMON_OPENSSL_VERSION
                                    "${PAIMON_OPENSSL_INCLUDE_DIR}")
    if(NOT PAIMON_OPENSSL_VERSION
       AND _PAIMON_OPENSSL_FROM_FIND_PACKAGE
       AND OPENSSL_VERSION)
        set(PAIMON_OPENSSL_VERSION "${OPENSSL_VERSION}")
    endif()
    if(NOT PAIMON_OPENSSL_VERSION OR PAIMON_OPENSSL_VERSION VERSION_LESS
                                     "${_PAIMON_OPENSSL_MIN_VERSION}")
        set(_PAIMON_OPENSSL_FAILURE_REASON
            "OpenSSL version '${PAIMON_OPENSSL_VERSION}' in '${PAIMON_OPENSSL_INCLUDE_DIR}' is older than required ${_PAIMON_OPENSSL_MIN_VERSION}"
        )
        unset(PAIMON_OPENSSL_INCLUDE_DIR)
        unset(PAIMON_OPENSSL_SSL_LIBRARY)
        unset(PAIMON_OPENSSL_CRYPTO_LIBRARY)
        unset(PAIMON_OPENSSL_SSL_FILE_TARGET)
        unset(PAIMON_OPENSSL_CRYPTO_FILE_TARGET)
    endif()
endif()

include(FindPackageHandleStandardArgs)
if(_PAIMON_OPENSSL_FAILURE_REASON)
    find_package_handle_standard_args(
        OpenSSLAlt
        REQUIRED_VARS PAIMON_OPENSSL_INCLUDE_DIR
                      PAIMON_OPENSSL_SSL_LIBRARY
                      PAIMON_OPENSSL_CRYPTO_LIBRARY
                      REASON_FAILURE_MESSAGE
                      "${_PAIMON_OPENSSL_FAILURE_REASON}")
else()
    find_package_handle_standard_args(
        OpenSSLAlt REQUIRED_VARS PAIMON_OPENSSL_INCLUDE_DIR PAIMON_OPENSSL_SSL_LIBRARY
                                 PAIMON_OPENSSL_CRYPTO_LIBRARY)
endif()

if(OpenSSLAlt_FOUND)
    string(REGEX REPLACE "[/\\\\]+$" "" _paimon_ossl_inc_clean
                         "${PAIMON_OPENSSL_INCLUDE_DIR}")
    get_filename_component(_paimon_ossl_inc_leaf "${_paimon_ossl_inc_clean}" NAME)
    if(_paimon_ossl_inc_leaf STREQUAL "include")
        get_filename_component(PAIMON_OPENSSL_ROOT_DIR "${_paimon_ossl_inc_clean}"
                               DIRECTORY)
    endif()
    unset(_paimon_ossl_inc_clean)
    unset(_paimon_ossl_inc_leaf)

    if(_PAIMON_OPENSSL_FROM_FIND_PACKAGE)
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
    else()
        find_package(Threads REQUIRED)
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
        set(PAIMON_OPENSSL_CRYPTO_FILE_TARGET paimon_openssl_crypto)
        set(PAIMON_OPENSSL_SSL_FILE_TARGET paimon_openssl_ssl)
    endif()
endif()

unset(_PAIMON_OPENSSL_FAILURE_REASON)
unset(_PAIMON_OPENSSL_FIND_ARGS)
unset(_PAIMON_OPENSSL_FROM_FIND_PACKAGE)
unset(_PAIMON_OPENSSL_MIN_VERSION)
unset(_PAIMON_OPENSSL_ROOTS)
