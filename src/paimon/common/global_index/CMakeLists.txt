# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set(PAIMON_GLOBAL_INDEX_SRC
    bitmap/bitmap_global_index_format.cpp
    bitmap/bitmap_global_indexer.cpp
    bitmap/bitmap_global_index_writer.cpp
    bitmap/bitmap_index_reader.cpp
    bitmap/lazy_filtered_bitmap_reader.cpp
    bitmap/bitmap_global_index_factory.cpp
    multivalue/multi_value_index_file_meta.cpp
    multivalue/multi_value_bitmap_index_reader.cpp
    multivalue/multi_value_global_indexer.cpp
    multivalue/multi_value_global_index_factory.cpp
    btree/btree_file_footer.cpp
    btree/btree_global_index_factory.cpp
    btree/btree_global_indexer.cpp
    btree/btree_global_index_reader.cpp
    btree/btree_global_index_writer.cpp
    sorted_file_global_index_reader.cpp
    sorted_file_meta_selector.cpp
    sorted_index_file_meta.cpp
    btree/lazy_filtered_btree_reader.cpp
    rangebitmap/range_bitmap_global_index.cpp
    rangebitmap/range_bitmap_global_index_factory.cpp
    offset_global_index_reader.cpp
    scored_global_index_result_utils.cpp
    union_global_index_reader.cpp)

add_paimon_lib(paimon_global_index
               SOURCES
               ${PAIMON_GLOBAL_INDEX_SRC}
               DEPENDENCIES
               paimon_shared
               paimon_file_index_shared
               STATIC_LINK_LIBS
               arrow
               fmt
               Threads::Threads
               SHARED_LINK_LIBS
               paimon_shared
               paimon_file_index_shared
               SHARED_LINK_FLAGS
               ${PAIMON_VERSION_SCRIPT_FLAGS})
