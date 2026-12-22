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

unset(PAIMON_CURL_INCLUDE_DIR CACHE)
unset(PAIMON_CURL_LIBRARY CACHE)
unset(PAIMON_CURL_INCLUDE_DIR)
unset(PAIMON_CURL_LIBRARY)
unset(PAIMON_CURL_FILE_TARGET)

set(_PAIMON_CURL_ROOTS ${CURL_ROOT} ${PAIMON_PACKAGE_PREFIX})
list(REMOVE_ITEM _PAIMON_CURL_ROOTS "")
set(_PAIMON_CURL_FIND_ARGS)
set(_PAIMON_CURL_NO_DEFAULT_PATH)
if(_PAIMON_CURL_ROOTS)
    set(_PAIMON_CURL_FIND_ARGS HINTS ${_PAIMON_CURL_ROOTS} NO_DEFAULT_PATH)
    set(_PAIMON_CURL_NO_DEFAULT_PATH NO_DEFAULT_PATH)
    if(CURL_DIR)
        set(_paimon_curl_dir_in_roots FALSE)
        foreach(_r IN LISTS _PAIMON_CURL_ROOTS)
            string(FIND "${CURL_DIR}" "${_r}" _pos)
            if(_pos EQUAL 0)
                set(_paimon_curl_dir_in_roots TRUE)
                break()
            endif()
        endforeach()
        if(NOT _paimon_curl_dir_in_roots)
            unset(CURL_DIR CACHE)
        endif()
        unset(_paimon_curl_dir_in_roots)
        unset(_pos)
        unset(_r)
    endif()
endif()

include(FindPackageUtils)

function(_paimon_curl_target_location OUT_LOC_VAR OUT_TARGET_VAR TARGET_NAME)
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

function(_paimon_curl_target_deps_valid OUT_VAR TARGET_NAME)
    set(_ok TRUE)
    if(TARGET "${TARGET_NAME}")
        set(_resolved "${TARGET_NAME}")
        get_target_property(_aliased "${_resolved}" ALIASED_TARGET)
        while(_aliased AND NOT _aliased MATCHES "-NOTFOUND$")
            set(_resolved "${_aliased}")
            get_target_property(_aliased "${_resolved}" ALIASED_TARGET)
        endwhile()
        get_target_property(_deps "${_resolved}" INTERFACE_LINK_LIBRARIES)
        if(_deps AND NOT _deps MATCHES "-NOTFOUND$")
            foreach(_dep IN LISTS _deps)
                set(_item "${_dep}")
                if(_item MATCHES "^\\$<LINK_ONLY:([^>]+)>$")
                    set(_item "${CMAKE_MATCH_1}")
                endif()
                if(_item MATCHES "^[A-Za-z0-9_.+-]+::[A-Za-z0-9_.+-]+$" AND NOT TARGET
                                                                            "${_item}")
                    set(_ok FALSE)
                    break()
                endif()
            endforeach()
        endif()
    else()
        set(_ok FALSE)
    endif()
    set(${OUT_VAR}
        "${_ok}"
        PARENT_SCOPE)
endfunction()

function(_paimon_curl_target_has_link_libs OUT_VAR TARGET_NAME)
    set(_has FALSE)
    if(TARGET "${TARGET_NAME}")
        set(_resolved "${TARGET_NAME}")
        get_target_property(_aliased "${_resolved}" ALIASED_TARGET)
        while(_aliased AND NOT _aliased MATCHES "-NOTFOUND$")
            set(_resolved "${_aliased}")
            get_target_property(_aliased "${_resolved}" ALIASED_TARGET)
        endwhile()
        foreach(_prop INTERFACE_LINK_LIBRARIES IMPORTED_LINK_INTERFACE_LIBRARIES)
            get_target_property(_val "${_resolved}" "${_prop}")
            if(_val AND NOT _val MATCHES "-NOTFOUND$")
                set(_has TRUE)
                break()
            endif()
        endforeach()
    endif()
    set(${OUT_VAR}
        "${_has}"
        PARENT_SCOPE)
endfunction()

function(_paimon_curl_find_static_deps
         OUT_LIBS_VAR
         OUT_DIRS_VAR
         OUT_OK_VAR
         LIB_PATH)
    set(_deps)
    set(_dirs)
    set(_ok FALSE)
    find_package(PkgConfig QUIET)
    if(PKG_CONFIG_EXECUTABLE AND LIB_PATH)
        get_filename_component(_lib_dir "${LIB_PATH}" DIRECTORY)
        get_filename_component(_prefix "${_lib_dir}" DIRECTORY)
        set(_pc_file "")
        foreach(_cand
                "${_lib_dir}/pkgconfig/libcurl.pc" "${_prefix}/lib/pkgconfig/libcurl.pc"
                "${_prefix}/lib64/pkgconfig/libcurl.pc"
                "${_prefix}/share/pkgconfig/libcurl.pc")
            if(EXISTS "${_cand}")
                set(_pc_file "${_cand}")
                break()
            endif()
        endforeach()

        set(_pc_target "")
        set(_saved_pc_path "$ENV{PKG_CONFIG_PATH}")
        set(_extra_pc_dirs)
        if(_pc_file)
            get_filename_component(_pc_dir "${_pc_file}" DIRECTORY)
            list(APPEND _extra_pc_dirs "${_pc_dir}")
            set(_pc_target "${_pc_file}")
        elseif(NOT _PAIMON_CURL_ROOTS AND NOT CURL_LIBRARY)
            execute_process(COMMAND "${PKG_CONFIG_EXECUTABLE}" --variable=libdir libcurl
                            RESULT_VARIABLE _pc_libdir_rc
                            OUTPUT_VARIABLE _pc_libdir
                            OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
            if(_pc_libdir_rc EQUAL 0 AND _pc_libdir)
                file(REAL_PATH "${_pc_libdir}" _pc_libdir_real)
                file(REAL_PATH "${_lib_dir}" _lib_dir_real)
                if(_pc_libdir_real STREQUAL _lib_dir_real)
                    set(_pc_target "libcurl")
                endif()
            endif()
        endif()

        if(PAIMON_OPENSSL_ROOT_DIR)
            foreach(_ssl_pc_dir "${PAIMON_OPENSSL_ROOT_DIR}/lib/pkgconfig"
                                "${PAIMON_OPENSSL_ROOT_DIR}/lib64/pkgconfig")
                if(EXISTS "${_ssl_pc_dir}")
                    list(APPEND _extra_pc_dirs "${_ssl_pc_dir}")
                endif()
            endforeach()
        endif()

        if(_pc_target)
            if(_extra_pc_dirs)
                string(JOIN ":" _pc_prefix_path ${_extra_pc_dirs})
                if(_saved_pc_path)
                    set(ENV{PKG_CONFIG_PATH} "${_pc_prefix_path}:${_saved_pc_path}")
                else()
                    set(ENV{PKG_CONFIG_PATH} "${_pc_prefix_path}")
                endif()
            endif()
            execute_process(COMMAND "${PKG_CONFIG_EXECUTABLE}" --static --libs
                                    "${_pc_target}"
                            RESULT_VARIABLE _pc_rc
                            OUTPUT_VARIABLE _pc_raw
                            OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
            set(ENV{PKG_CONFIG_PATH} "${_saved_pc_path}")
            if(_pc_rc EQUAL 0 AND _pc_raw)
                file(REAL_PATH "${LIB_PATH}" _lib_real)
                separate_arguments(_tokens UNIX_COMMAND "${_pc_raw}")
                list(LENGTH _tokens _token_count)
                set(_idx 0)
                while(_idx LESS _token_count)
                    list(GET _tokens ${_idx} _tok)
                    if(_tok STREQUAL "-lcurl")
                        # Skip libcurl itself; already provided by target.
                    elseif(_tok MATCHES "^-L(.+)$")
                        list(APPEND _dirs "${CMAKE_MATCH_1}")
                    elseif(_tok STREQUAL "-framework")
                        math(EXPR _next_idx "${_idx} + 1")
                        if(_next_idx LESS _token_count)
                            list(GET _tokens ${_next_idx} _fw)
                            list(APPEND _deps "-framework ${_fw}")
                            set(_idx ${_next_idx})
                        endif()
                    else()
                        set(_is_self FALSE)
                        if(EXISTS "${_tok}")
                            file(REAL_PATH "${_tok}" _tok_real)
                            if(_tok_real STREQUAL _lib_real)
                                set(_is_self TRUE)
                            endif()
                        endif()
                        if(NOT _is_self)
                            list(APPEND _deps "${_tok}")
                        endif()
                    endif()
                    math(EXPR _idx "${_idx} + 1")
                endwhile()
                if(_deps)
                    set(_ok TRUE)
                endif()
            endif()
        endif()
    endif()
    set(${OUT_LIBS_VAR}
        "${_deps}"
        PARENT_SCOPE)
    set(${OUT_DIRS_VAR}
        "${_dirs}"
        PARENT_SCOPE)
    set(${OUT_OK_VAR}
        "${_ok}"
        PARENT_SCOPE)
endfunction()

set(_PAIMON_CURL_TARGETS)
if(PAIMON_DEPENDENCY_USE_SHARED)
    list(APPEND
         _PAIMON_CURL_TARGETS
         CURL::libcurl_shared
         CURL::libcurl
         CURL::libcurl_static)
else()
    list(APPEND
         _PAIMON_CURL_TARGETS
         CURL::libcurl_static
         CURL::libcurl
         CURL::libcurl_shared)
endif()

set(_PAIMON_CURL_TARGET)
set(_PAIMON_CURL_FROM_CONFIG FALSE)
if(NOT CURL_LIBRARY AND NOT CURL_NO_CURL_CMAKE)
    find_package(CURL CONFIG QUIET ${_PAIMON_CURL_FIND_ARGS})
    if(CURL_FOUND)
        foreach(_target IN LISTS _PAIMON_CURL_TARGETS)
            if(TARGET ${_target})
                _paimon_curl_target_deps_valid(_paimon_curl_target_ok ${_target})
                if(_paimon_curl_target_ok)
                    set(_PAIMON_CURL_TARGET ${_target})
                    set(_PAIMON_CURL_FROM_CONFIG TRUE)
                    break()
                endif()
            endif()
        endforeach()
    endif()
endif()

if(NOT _PAIMON_CURL_TARGET
   AND NOT _PAIMON_CURL_ROOTS
   AND NOT CURL_LIBRARY)
    find_package(CURL MODULE QUIET)
    if(CURL_FOUND AND TARGET CURL::libcurl)
        _paimon_curl_target_deps_valid(_paimon_curl_target_ok CURL::libcurl)
        if(_paimon_curl_target_ok)
            set(_PAIMON_CURL_TARGET CURL::libcurl)
        endif()
    endif()
endif()

set(_PAIMON_CURL_STATIC_DEPS)
set(_PAIMON_CURL_STATIC_LIB_DIRS)
set(_PAIMON_CURL_FAILURE_REASON "")

if(_PAIMON_CURL_TARGET)
    paimon_find_target_headers(PAIMON_CURL_INCLUDE_DIR
                               ${_PAIMON_CURL_TARGET}
                               NAMES
                               curl/curl.h
                               HINTS
                               ${CURL_INCLUDE_DIRS}
                               ${CURL_INCLUDE_DIR}
                               ${_PAIMON_CURL_FIND_ARGS})
    if(NOT PAIMON_CURL_INCLUDE_DIR AND CURL_INCLUDE_DIRS)
        list(GET CURL_INCLUDE_DIRS 0 PAIMON_CURL_INCLUDE_DIR)
    endif()
    if(NOT PAIMON_CURL_INCLUDE_DIR AND CURL_INCLUDE_DIR)
        set(PAIMON_CURL_INCLUDE_DIR "${CURL_INCLUDE_DIR}")
    endif()

    _paimon_curl_target_location(PAIMON_CURL_LIBRARY PAIMON_CURL_FILE_TARGET
                                 ${_PAIMON_CURL_TARGET})
    if(NOT PAIMON_CURL_LIBRARY)
        string(TOUPPER "${CMAKE_BUILD_TYPE}" _paimon_curl_cfg)
        if(_paimon_curl_cfg STREQUAL "DEBUG" AND CURL_LIBRARY_DEBUG)
            set(PAIMON_CURL_LIBRARY "${CURL_LIBRARY_DEBUG}")
        elseif(CURL_LIBRARY_RELEASE)
            set(PAIMON_CURL_LIBRARY "${CURL_LIBRARY_RELEASE}")
        elseif(CURL_LIBRARY)
            set(PAIMON_CURL_LIBRARY "${CURL_LIBRARY}")
        elseif(CURL_LIBRARIES)
            list(GET CURL_LIBRARIES 0 PAIMON_CURL_LIBRARY)
        endif()
        unset(_paimon_curl_cfg)
    endif()

    if(PAIMON_CURL_LIBRARY MATCHES "\\.(a|lib)$")
        set(_paimon_curl_has_deps FALSE)
        if(_PAIMON_CURL_FROM_CONFIG)
            _paimon_curl_target_has_link_libs(_paimon_curl_has_deps
                                              ${_PAIMON_CURL_TARGET})
        endif()
        if(NOT _paimon_curl_has_deps)
            _paimon_curl_find_static_deps(_PAIMON_CURL_STATIC_DEPS
                                          _PAIMON_CURL_STATIC_LIB_DIRS
                                          _paimon_curl_static_ok "${PAIMON_CURL_LIBRARY}")
            if(NOT _paimon_curl_static_ok)
                set(_PAIMON_CURL_FAILURE_REASON
                    "Static libcurl '${PAIMON_CURL_LIBRARY}' has no CMake target link dependencies or pkg-config static metadata"
                )
                unset(PAIMON_CURL_LIBRARY)
                unset(PAIMON_CURL_FILE_TARGET)
            endif()
        endif()
    endif()

    include(FindPackageHandleStandardArgs)
    if(_PAIMON_CURL_FAILURE_REASON)
        find_package_handle_standard_args(
            CURLAlt REQUIRED_VARS PAIMON_CURL_INCLUDE_DIR PAIMON_CURL_LIBRARY
                                  REASON_FAILURE_MESSAGE "${_PAIMON_CURL_FAILURE_REASON}")
    else()
        find_package_handle_standard_args(CURLAlt REQUIRED_VARS PAIMON_CURL_INCLUDE_DIR
                                                                PAIMON_CURL_LIBRARY)
    endif()

    if(CURLAlt_FOUND AND NOT TARGET paimon_curl)
        if(NOT _PAIMON_CURL_FROM_CONFIG AND PAIMON_CURL_LIBRARY MATCHES "\\.(a|lib)$")
            add_library(paimon_curl UNKNOWN IMPORTED GLOBAL)
            set_target_properties(paimon_curl
                                  PROPERTIES IMPORTED_LOCATION "${PAIMON_CURL_LIBRARY}"
                                             INTERFACE_INCLUDE_DIRECTORIES
                                             "${PAIMON_CURL_INCLUDE_DIR}")
            set_property(TARGET paimon_curl
                         APPEND
                         PROPERTY INTERFACE_COMPILE_DEFINITIONS CURL_STATICLIB)
            if(_PAIMON_CURL_STATIC_LIB_DIRS)
                set_property(TARGET paimon_curl
                             APPEND
                             PROPERTY INTERFACE_LINK_DIRECTORIES
                                      ${_PAIMON_CURL_STATIC_LIB_DIRS})
            endif()
            if(_PAIMON_CURL_STATIC_DEPS)
                target_link_libraries(paimon_curl INTERFACE ${_PAIMON_CURL_STATIC_DEPS})
            endif()
            set(PAIMON_CURL_FILE_TARGET paimon_curl)
        else()
            add_library(paimon_curl INTERFACE IMPORTED GLOBAL)
            set_target_properties(paimon_curl PROPERTIES INTERFACE_INCLUDE_DIRECTORIES
                                                         "${PAIMON_CURL_INCLUDE_DIR}")
            target_link_libraries(paimon_curl INTERFACE ${_PAIMON_CURL_TARGET})
            if(PAIMON_CURL_LIBRARY MATCHES "\\.(a|lib)$")
                set_property(TARGET paimon_curl
                             APPEND
                             PROPERTY INTERFACE_COMPILE_DEFINITIONS CURL_STATICLIB)
                if(_PAIMON_CURL_STATIC_LIB_DIRS)
                    set_property(TARGET paimon_curl
                                 APPEND
                                 PROPERTY INTERFACE_LINK_DIRECTORIES
                                          ${_PAIMON_CURL_STATIC_LIB_DIRS})
                endif()
                if(_PAIMON_CURL_STATIC_DEPS)
                    target_link_libraries(paimon_curl
                                          INTERFACE ${_PAIMON_CURL_STATIC_DEPS})
                endif()
            endif()
        endif()
    endif()
else()
    set(_PAIMON_CURL_INC_HINTS ${CURL_INCLUDE_DIRS} ${CURL_INCLUDE_DIR})
    if(CURL_LIBRARY AND EXISTS "${CURL_LIBRARY}")
        get_filename_component(_paimon_curl_lib_dir "${CURL_LIBRARY}" DIRECTORY)
        get_filename_component(_paimon_curl_lib_prefix "${_paimon_curl_lib_dir}"
                               DIRECTORY)
        list(APPEND _PAIMON_CURL_INC_HINTS "${_paimon_curl_lib_prefix}/include")
        unset(_paimon_curl_lib_dir)
        unset(_paimon_curl_lib_prefix)
    endif()
    find_package(PkgConfig QUIET)
    if(PkgConfig_FOUND AND NOT _PAIMON_CURL_ROOTS)
        pkg_check_modules(PC_curl QUIET libcurl)
    endif()

    find_path(PAIMON_CURL_INCLUDE_DIR
              NAMES curl/curl.h
              HINTS ${_PAIMON_CURL_INC_HINTS} ${PC_curl_INCLUDE_DIRS}
                    ${_PAIMON_CURL_ROOTS}
              PATH_SUFFIXES include NO_CACHE ${_PAIMON_CURL_NO_DEFAULT_PATH})

    if(CURL_LIBRARY AND EXISTS "${CURL_LIBRARY}")
        set(PAIMON_CURL_LIBRARY "${CURL_LIBRARY}")
    else()
        set(_PAIMON_CURL_LIB_NAMES curl libcurl)
        if(NOT PAIMON_DEPENDENCY_USE_SHARED AND UNIX)
            list(PREPEND _PAIMON_CURL_LIB_NAMES
                 "${CMAKE_STATIC_LIBRARY_PREFIX}curl${CMAKE_STATIC_LIBRARY_SUFFIX}")
        endif()
        find_library(PAIMON_CURL_LIBRARY
                     NAMES ${_PAIMON_CURL_LIB_NAMES}
                     HINTS ${PC_curl_LIBRARY_DIRS} ${_PAIMON_CURL_ROOTS}
                     PATH_SUFFIXES lib lib64 NO_CACHE ${_PAIMON_CURL_NO_DEFAULT_PATH})
        unset(_PAIMON_CURL_LIB_NAMES)
    endif()

    if(PAIMON_CURL_LIBRARY MATCHES "\\.(a|lib)$")
        _paimon_curl_find_static_deps(_PAIMON_CURL_STATIC_DEPS
                                      _PAIMON_CURL_STATIC_LIB_DIRS _paimon_curl_static_ok
                                      "${PAIMON_CURL_LIBRARY}")
        if(NOT _paimon_curl_static_ok)
            set(_PAIMON_CURL_FAILURE_REASON
                "Static libcurl '${PAIMON_CURL_LIBRARY}' has no pkg-config static link metadata"
            )
            unset(PAIMON_CURL_LIBRARY)
        endif()
    endif()

    include(FindPackageHandleStandardArgs)
    if(_PAIMON_CURL_FAILURE_REASON)
        find_package_handle_standard_args(
            CURLAlt REQUIRED_VARS PAIMON_CURL_INCLUDE_DIR PAIMON_CURL_LIBRARY
                                  REASON_FAILURE_MESSAGE "${_PAIMON_CURL_FAILURE_REASON}")
    else()
        find_package_handle_standard_args(CURLAlt REQUIRED_VARS PAIMON_CURL_INCLUDE_DIR
                                                                PAIMON_CURL_LIBRARY)
    endif()

    if(CURLAlt_FOUND AND NOT TARGET paimon_curl)
        add_library(paimon_curl UNKNOWN IMPORTED GLOBAL)
        set_target_properties(paimon_curl
                              PROPERTIES IMPORTED_LOCATION "${PAIMON_CURL_LIBRARY}"
                                         INTERFACE_INCLUDE_DIRECTORIES
                                         "${PAIMON_CURL_INCLUDE_DIR}")
        if(PAIMON_CURL_LIBRARY MATCHES "\\.(a|lib)$")
            set_property(TARGET paimon_curl
                         APPEND
                         PROPERTY INTERFACE_COMPILE_DEFINITIONS CURL_STATICLIB)
            if(_PAIMON_CURL_STATIC_LIB_DIRS)
                set_property(TARGET paimon_curl
                             APPEND
                             PROPERTY INTERFACE_LINK_DIRECTORIES
                                      ${_PAIMON_CURL_STATIC_LIB_DIRS})
            endif()
            if(_PAIMON_CURL_STATIC_DEPS)
                target_link_libraries(paimon_curl INTERFACE ${_PAIMON_CURL_STATIC_DEPS})
            endif()
        endif()
    endif()
    if(CURLAlt_FOUND)
        set(PAIMON_CURL_FILE_TARGET paimon_curl)
    endif()
    unset(_PAIMON_CURL_INC_HINTS)
endif()

unset(_PAIMON_CURL_FAILURE_REASON)
unset(_PAIMON_CURL_FIND_ARGS)
unset(_PAIMON_CURL_FROM_CONFIG)
unset(_PAIMON_CURL_NO_DEFAULT_PATH)
unset(_PAIMON_CURL_ROOTS)
unset(_PAIMON_CURL_STATIC_DEPS)
unset(_PAIMON_CURL_STATIC_LIB_DIRS)
unset(_PAIMON_CURL_TARGET)
unset(_PAIMON_CURL_TARGETS)
