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

# Helpers for PAIMON_USE_STATIC_CURL_OPENSSL=ON: validate that libcurl and
# OpenSSL resolve to static archives and attach transitive static link
# dependencies to CURL::libcurl so shared libraries hide curl/OpenSSL symbols
# via src/paimon/symbols.map and -Wl,--exclude-libs,ALL.

function(paimon_validate_static_curl_openssl_libs
         CURL_LIB
         SSL_LIB
         CRYPTO_LIB
         OUT_ERROR)
    set(_err "")
    if(NOT CURL_LIB)
        set(_err "PAIMON_USE_STATIC_CURL_OPENSSL=ON requires a static libcurl archive, "
                 "but CURL_LIBRARY is empty; pass -DCURL_LIBRARY=/path/to/libcurl.a")
    elseif(NOT CURL_LIB MATCHES "\\.(a|lib)$")
        set(_err "PAIMON_USE_STATIC_CURL_OPENSSL=ON requires a static libcurl archive, "
                 "got '${CURL_LIB}'; pass -DCURL_LIBRARY=/path/to/libcurl.a")
    elseif(NOT SSL_LIB OR NOT SSL_LIB MATCHES "\\.(a|lib)$")
        set(_err
            "PAIMON_USE_STATIC_CURL_OPENSSL=ON requires a static OpenSSL SSL archive, "
            "got '${SSL_LIB}'; install static OpenSSL libraries or set OPENSSL_ROOT_DIR")
    elseif(NOT CRYPTO_LIB OR NOT CRYPTO_LIB MATCHES "\\.(a|lib)$")
        set(_err
            "PAIMON_USE_STATIC_CURL_OPENSSL=ON requires a static OpenSSL Crypto archive, "
            "got '${CRYPTO_LIB}'; install static OpenSSL libraries or set OPENSSL_ROOT_DIR"
        )
    endif()
    string(CONCAT _err_str ${_err})
    set(${OUT_ERROR}
        "${_err_str}"
        PARENT_SCOPE)
endfunction()

function(paimon_configure_static_curl_target)
    if(NOT TARGET CURL::libcurl)
        message(FATAL_ERROR "PAIMON_USE_STATIC_CURL_OPENSSL=ON requires imported target CURL::libcurl"
        )
    endif()

    set(_paimon_curl_loc "")
    foreach(_prop IMPORTED_LOCATION IMPORTED_LOCATION_RELEASE IMPORTED_LOCATION_NOCONFIG
                  IMPORTED_LOCATION_DEBUG)
        get_target_property(_cand CURL::libcurl ${_prop})
        if(_cand AND NOT _cand MATCHES "-NOTFOUND$")
            set(_paimon_curl_loc "${_cand}")
            break()
        endif()
    endforeach()
    if(NOT _paimon_curl_loc)
        set(_paimon_curl_loc "${CURL_LIBRARIES}")
    endif()

    paimon_validate_static_curl_openssl_libs(
        "${_paimon_curl_loc}" "${OPENSSL_SSL_LIBRARY}" "${OPENSSL_CRYPTO_LIBRARY}"
        _validation_err)
    if(_validation_err)
        message(FATAL_ERROR "${_validation_err}")
    endif()

    set_property(TARGET CURL::libcurl
                 APPEND
                 PROPERTY INTERFACE_LINK_LIBRARIES
                          OpenSSL::SSL
                          OpenSSL::Crypto
                          Threads::Threads
                          ${CMAKE_DL_LIBS})
    set_property(TARGET CURL::libcurl
                 APPEND
                 PROPERTY INTERFACE_COMPILE_DEFINITIONS CURL_STATICLIB)
endfunction()
