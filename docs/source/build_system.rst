.. Licensed to the Apache Software Foundation (ASF) under one
.. or more contributor license agreements.  See the NOTICE file
.. distributed with this work for additional information
.. regarding copyright ownership.  The ASF licenses this file
.. to you under the Apache License, Version 2.0 (the
.. "License"); you may not use this file except in compliance
.. with the License.  You may obtain a copy of the License at

..   http://www.apache.org/licenses/LICENSE-2.0

.. Unless required by applicable law or agreed to in writing,
.. software distributed under the License is distributed on an
.. "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
.. KIND, either express or implied.  See the License for the
.. specific language governing permissions and limitations
.. under the License.

.. default-domain:: cpp
.. highlight:: cpp

=============================
Integrating Apache Paimon C++
=============================

This section assumes that you have already built and installed the Paimon C++
libraries on your system after :ref:`building them yourself <building-paimon-cpp>`.
The installed Paimon public API supports C++17 and exchanges columnar data
through the Arrow C Data Interface. To use the Apache Arrow C++ library for
creating and consuming this data, install it separately and compile with the
language standard required by that Arrow version.

The recommended way to integrate the Paimon C++ libraries into your C++ project
is to use CMake's `find_package <https://cmake.org/cmake/help/latest/command/find_package.html>`_
function to locate and integrate dependencies.

CMake
=====

Quick Start
-----------

This ``CMakeLists.txt`` links ``my_example.cc`` with Arrow C++ 26, the Paimon C++
shared library, and the Parquet and local file system plugins. A consumer using
the C Data Interface directly can compile as C++17 and link
``Paimon::paimon_shared`` plus any Paimon plugins it needs. Paimon's public
headers forward-declare the Arrow C Data structs. Include ``<arrow/c/abi.h>``
from your Arrow provider when you need the complete definitions, including
when destroying an owning pointer to an Arrow C Data struct. Applications
that included ``<paimon/arrow/abi.h>`` should switch to ``<arrow/c/abi.h>``.
The C ABI header can be used without linking the Arrow C++ library.

.. code-block:: cmake

   cmake_minimum_required(VERSION 3.22)

   project(MyExample)

   set(CMAKE_CXX_STANDARD 20)
   set(CMAKE_CXX_STANDARD_REQUIRED ON)

   # Arrow's static package may export LZ4 under a different target name.
   find_package(lz4 CONFIG QUIET)
   if(TARGET LZ4::lz4_static AND NOT TARGET LZ4::lz4)
     add_library(LZ4::lz4 ALIAS LZ4::lz4_static)
   elseif(TARGET lz4::lz4 AND NOT TARGET LZ4::lz4)
     add_library(LZ4::lz4 ALIAS lz4::lz4)
   endif()

   find_package(Arrow CONFIG REQUIRED)
   find_package(Paimon CONFIG REQUIRED)

   if(TARGET Arrow::arrow_shared)
     set(PAIMON_ARROW_TARGET Arrow::arrow_shared)
   elseif(TARGET Arrow::arrow_static)
     set(PAIMON_ARROW_TARGET Arrow::arrow_static)
   else()
     message(FATAL_ERROR "No supported Arrow CMake target is available")
   endif()

   add_executable(my_example my_example.cc)
   target_link_libraries(my_example PRIVATE ${PAIMON_ARROW_TARGET}
                                            Paimon::paimon_shared
                                            Paimon::paimon_parquet_file_format_shared
                                            Paimon::paimon_local_file_system_shared)

Available variables and targets
-------------------------------

The directive ``find_package(Paimon REQUIRED)`` instructs CMake to locate a
Paimon C++ installation on your system. If successful, it sets ``Paimon_FOUND``
to true if the Paimon C++ libraries were found.

It defines the following supported imported target:

* ``Paimon::paimon_shared`` links to the Paimon shared libraries

Static targets such as ``Paimon::paimon_static`` may also be present when
Paimon is built with ``PAIMON_BUILD_STATIC=ON``. They are not currently
supported as standalone installed targets because their exported link
interfaces do not include every third-party dependency. Installed consumers
should use the shared targets.

Optional plugins (built-in file formats, file systems, and index)
-----------------------------------------------------------------

Paimon provides a set of built-in optional plugins that you can link to as needed:

- File format plugins:

  - ``Paimon::paimon_parquet_file_format_shared``
  - ``Paimon::paimon_orc_file_format_shared``
  - ``Paimon::paimon_avro_file_format_shared``
  - ``Paimon::paimon_blob_file_format_shared``
  - ``Paimon::paimon_lance_file_format_shared``
  - ``Paimon::paimon_mosaic_file_format_shared``
  - ``Paimon::paimon_vortex_file_format_shared``
  - ``Paimon::paimon_nimble_file_format_shared``

- File system plugins:

  - ``Paimon::paimon_local_file_system_shared``
  - ``Paimon::paimon_jindo_file_system_shared``
  - ``Paimon::paimon_oss_file_system_shared``
  - ``Paimon::paimon_s3_file_system_shared``

- Index plugins:

  - ``Paimon::paimon_file_index_shared``
  - ``Paimon::paimon_global_index_shared``
  - ``Paimon::paimon_lumina_index_shared``
  - ``Paimon::paimon_lucene_index_shared``
  - ``Paimon::paimon_full_text_index_shared``

.. note::

  A plugin target only exists when its component is enabled. ``parquet``,
  ``blob``, ``local``, ``file_index`` and ``global_index`` are always built; the
  others require the matching ``PAIMON_ENABLE_*`` flag described in
  :ref:`cpp_build_optional_components`.

.. note::

  Static plugin targets have the same installed-consumer limitation as
  ``Paimon::paimon_static`` and should not be used as standalone imported
  targets.
