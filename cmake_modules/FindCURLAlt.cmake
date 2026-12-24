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

function(_paimon_find_system_curl OUT_FROM_CONFIG)
    set(_root "${CURL_ROOT}")
    if(NOT _root)
        set(_root "${PAIMON_PACKAGE_PREFIX}")
    endif()
    if(_root)
        set(_args PATHS "${_root}" NO_DEFAULT_PATH)
    endif()

    if(NOT CURL_NO_CURL_CMAKE AND NOT CURL_LIBRARY)
        if(CURL_DIR)
            find_package(CURL
                         7.62.0
                         CONFIG
                         REQUIRED
                         NO_DEFAULT_PATH)
        else()
            find_package(CURL
                         7.62.0
                         CONFIG
                         QUIET
                         ${_args})
            # A failed probe can cache CURL_DIR and make the next configure require it.
            if(NOT CURL_FOUND)
                unset(CURL_DIR CACHE)
            endif()
        endif()
        if(CURL_FOUND)
            set(${OUT_FROM_CONFIG}
                TRUE
                PARENT_SCOPE)
            return()
        endif()
    endif()

    # Keep explicit roots strict even when no CURLConfig.cmake is installed.
    if(_root)
        find_path(CURL_INCLUDE_DIR
                  NAMES curl/curl.h ${_args}
                  PATH_SUFFIXES include NO_CACHE REQUIRED)
        if(NOT CURL_LIBRARY)
            find_library(_file
                         NAMES curl libcurl ${_args}
                         PATH_SUFFIXES lib lib64 NO_CACHE REQUIRED)
            set(CURL_LIBRARY "${_file}")
        endif()
    elseif(CURL_LIBRARY AND NOT CURL_INCLUDE_DIR)
        # Prefer headers from the selected library's prefix before FindCURL searches the host.
        get_filename_component(_lib_dir "${CURL_LIBRARY}" DIRECTORY)
        get_filename_component(_prefix "${_lib_dir}" DIRECTORY)
        find_path(CURL_INCLUDE_DIR
                  NAMES curl/curl.h
                  PATHS "${_prefix}/include"
                  NO_DEFAULT_PATH NO_CACHE)
    endif()
    if(CURL_LIBRARY)
        # Use the selected library for both configurations of CURL::libcurl.
        set(CURL_LIBRARY_RELEASE "${CURL_LIBRARY}")
        set(CURL_LIBRARY_DEBUG "${CURL_LIBRARY}")
    endif()
    set(CURL_NO_CURL_CMAKE ON)
    find_package(CURL 7.62.0 MODULE REQUIRED)
    set(${OUT_FROM_CONFIG}
        FALSE
        PARENT_SCOPE)
endfunction()

# Only use metadata for the chosen archive. A host libcurl.pc can describe
# a different TLS backend and a different set of private dependencies.
function(_paimon_link_static_curl_deps archive)
    find_package(PkgConfig REQUIRED)
    get_filename_component(_dir "${archive}" DIRECTORY)
    find_file(_pc libcurl.pc
              PATHS "${_dir}/pkgconfig" "${_dir}/../share/pkgconfig"
              NO_DEFAULT_PATH NO_CACHE)
    if(NOT _pc)
        pkg_get_variable(_libdir libcurl libdir)
        if(_libdir STREQUAL _dir)
            # Pin libcurl.pc before changing the search path for its dependencies.
            pkg_get_variable(_pc_dir libcurl pcfiledir)
            set(_pc "${_pc_dir}/libcurl.pc")
        endif()
    endif()
    if(_pc)
        set(_pkg_config "${PKG_CONFIG_EXECUTABLE}")
        if(PAIMON_OPENSSL_ROOT_DIR)
            # Resolve libcurl's OpenSSL dependencies from the prefix selected by Paimon.
            list(PREPEND
                 _pkg_config
                 "${CMAKE_COMMAND}"
                 -E
                 env
                 --modify
                 "PKG_CONFIG_PATH=path_list_prepend:${PAIMON_OPENSSL_ROOT_DIR}/lib64/pkgconfig"
                 --modify
                 "PKG_CONFIG_PATH=path_list_prepend:${PAIMON_OPENSSL_ROOT_DIR}/lib/pkgconfig"
                 --)
        endif()
        execute_process(COMMAND ${_pkg_config} --static --libs "${_pc}"
                        OUTPUT_VARIABLE _flags
                        OUTPUT_STRIP_TRAILING_WHITESPACE COMMAND_ERROR_IS_FATAL ANY)
        separate_arguments(_flags UNIX_COMMAND "${_flags}")
        list(REMOVE_ITEM _flags -lcurl "${archive}")
    endif()
    if(NOT _flags)
        message(FATAL_ERROR "Static libcurl '${archive}' requires link dependencies "
                            "from a CMake target or matching libcurl.pc. "
                            "Set PKG_CONFIG_PATH or use -DCURL_OPENSSL_SOURCE=BUNDLED.")
    endif()
    target_link_libraries(paimon_curl INTERFACE ${_flags})
endfunction()

_paimon_find_system_curl(_curl_from_config)
set(_target CURL::libcurl)
if(PAIMON_DEPENDENCY_USE_SHARED AND TARGET CURL::libcurl_shared)
    set(_target CURL::libcurl_shared)
elseif(NOT PAIMON_DEPENDENCY_USE_SHARED AND TARGET CURL::libcurl_static)
    set(_target CURL::libcurl_static)
endif()

paimon_find_target_headers(PAIMON_CURL_INCLUDE_DIR ${_target} NAMES curl/curl.h)
include(FindPackageHandleStandardArgs)
find_package_handle_standard_args(CURLAlt REQUIRED_VARS PAIMON_CURL_INCLUDE_DIR)

if(CURLAlt_FOUND AND NOT TARGET paimon_curl)
    add_library(paimon_curl INTERFACE IMPORTED GLOBAL)
    get_target_property(_type ${_target} TYPE)
    if(NOT _type STREQUAL "INTERFACE_LIBRARY")
        set(PAIMON_CURL_FILE_TARGET ${_target})
        get_target_property(PAIMON_CURL_LIBRARY ${_target} LOCATION)
    endif()
    if(_type STREQUAL "STATIC_LIBRARY" OR PAIMON_CURL_LIBRARY MATCHES "\\.a$")
        target_compile_definitions(paimon_curl INTERFACE CURL_STATICLIB)
        if(_curl_from_config)
            target_link_libraries(paimon_curl INTERFACE ${_target})
            get_target_property(_deps ${_target} INTERFACE_LINK_LIBRARIES)
        else()
            # FindCURL can attach the host's shared libcurl to a selected static archive.
            target_include_directories(paimon_curl INTERFACE "${PAIMON_CURL_INCLUDE_DIR}")
            target_link_libraries(paimon_curl INTERFACE "$<TARGET_FILE:${_target}>")
            set(_deps "")
        endif()
        if(NOT _deps)
            _paimon_link_static_curl_deps("${PAIMON_CURL_LIBRARY}")
        endif()
    else()
        target_link_libraries(paimon_curl INTERFACE ${_target})
    endif()
endif()
