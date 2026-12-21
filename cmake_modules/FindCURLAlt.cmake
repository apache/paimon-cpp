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

set(_PAIMON_CURL_ROOTS ${CURL_ROOT} ${PAIMON_PACKAGE_PREFIX})
list(REMOVE_ITEM _PAIMON_CURL_ROOTS "")
if(_PAIMON_CURL_ROOTS)
    set(_PAIMON_CURL_FIND_ARGS HINTS ${_PAIMON_CURL_ROOTS} NO_DEFAULT_PATH)
endif()

include(FindPackageUtils)

function(_paimon_curl_target_location OUT_VAR TARGET_NAME)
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

if(NOT CURL_LIBRARY)
    find_package(CURL CONFIG QUIET ${_PAIMON_CURL_FIND_ARGS})
endif()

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
if(NOT CURL_LIBRARY)
    foreach(_target IN LISTS _PAIMON_CURL_TARGETS)
        if(TARGET ${_target})
            set(_PAIMON_CURL_TARGET ${_target})
            break()
        endif()
    endforeach()
endif()

if(NOT _PAIMON_CURL_TARGET AND NOT _PAIMON_CURL_ROOTS)
    find_package(CURL MODULE QUIET)
    if(TARGET CURL::libcurl)
        set(_PAIMON_CURL_TARGET CURL::libcurl)
    endif()
endif()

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

    _paimon_curl_target_location(PAIMON_CURL_LIBRARY ${_PAIMON_CURL_TARGET})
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

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(CURLAlt REQUIRED_VARS PAIMON_CURL_INCLUDE_DIR
                                                            PAIMON_CURL_LIBRARY)

    if(CURLAlt_FOUND AND NOT TARGET paimon_curl)
        add_library(paimon_curl INTERFACE IMPORTED GLOBAL)
        set_target_properties(paimon_curl PROPERTIES INTERFACE_INCLUDE_DIRECTORIES
                                                     "${PAIMON_CURL_INCLUDE_DIR}")
        target_link_libraries(paimon_curl INTERFACE ${_PAIMON_CURL_TARGET})
    endif()
else()
    find_package(PkgConfig QUIET)
    if(PkgConfig_FOUND AND NOT _PAIMON_CURL_ROOTS)
        pkg_check_modules(PC_curl QUIET libcurl)
    endif()

    find_path(PAIMON_CURL_INCLUDE_DIR
              NAMES curl/curl.h ${_PAIMON_CURL_FIND_ARGS}
              HINTS ${PC_curl_INCLUDE_DIRS}
              PATH_SUFFIXES include)

    set(_PAIMON_CURL_LIB_NAMES curl libcurl)
    if(NOT PAIMON_DEPENDENCY_USE_SHARED AND UNIX)
        list(PREPEND _PAIMON_CURL_LIB_NAMES
             "${CMAKE_STATIC_LIBRARY_PREFIX}curl${CMAKE_STATIC_LIBRARY_SUFFIX}")
    endif()
    find_library(PAIMON_CURL_LIBRARY
                 NAMES ${_PAIMON_CURL_LIB_NAMES} ${_PAIMON_CURL_FIND_ARGS}
                 HINTS ${PC_curl_LIBRARY_DIRS}
                 PATH_SUFFIXES lib lib64)

    include(FindPackageHandleStandardArgs)
    find_package_handle_standard_args(CURLAlt REQUIRED_VARS PAIMON_CURL_INCLUDE_DIR
                                                            PAIMON_CURL_LIBRARY)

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
            if(PC_curl_STATIC_LIBRARIES)
                foreach(_pc_lib IN LISTS PC_curl_STATIC_LIBRARIES)
                    if(NOT _pc_lib STREQUAL "curl")
                        target_link_libraries(paimon_curl INTERFACE "${_pc_lib}")
                    endif()
                endforeach()
            endif()
        endif()
    endif()
    unset(_PAIMON_CURL_LIB_NAMES)
endif()

unset(_PAIMON_CURL_FIND_ARGS)
unset(_PAIMON_CURL_ROOTS)
unset(_PAIMON_CURL_TARGET)
unset(_PAIMON_CURL_TARGETS)
