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

Parquet Metadata Cache
======================

Overview
--------

Paimon C++ shares parsed Parquet metadata across readers of an immutable file.
``Build()`` populates only the ``parquet::FileMetaData`` entry. A cache hit lets
Arrow open the file with the existing object and skip reading and decoding the
footer. Queries add ``parquet::ColumnIndex`` and ``parquet::OffsetIndex`` objects
as needed for page filtering, bitmap trimming and projected reads.

Each row group has up to two entries. The first request for an offset index
loads and parses the available offset indexes for all physical leaf columns in
that row group. A request for a column index does the same for column indexes.
Bitmap reads can therefore populate just the offsets. Predicate filtering can
use both entries. Later queries can change columns and reuse the same entries.

This bounds the number of entries per file to one plus twice the row group
count. On wide tables, even a single-column query can incur the cost of parsing
a whole row group's indexes of the requested type. Each reader owns its stream,
read settings and page index readers. Data pages and dictionary values stay out
of this cache.

Configuration
-------------

Parquet metadata caching is disabled by default. Embedding applications that
need it can provide a custom ``Cache`` implementation and inject it through
``ScanContextBuilder`` or ``ReadContextBuilder``. Parquet reader builders
receive the cache from the read context and create cache keys with
``CacheKind::DATA_FILE_FOOTER`` internally.

The footer key uses the file URI with position and length both set to ``-1``.
For page indexes, the position is the zero-based row group number. The length
identifies the index type, with ``-2`` for column indexes and ``-3`` for offset
indexes. Each value holds an immutable vector indexed by physical leaf ordinal,
with empty slots for missing indexes. Custom caches must preserve the type and
lifetime of the parsed objects.

The cache estimates each entry's size in bytes. For the footer, it counts the encoded size and
object overhead. For indexes, it counts the parsed arrays, vector headers and
encoded bounds. Each estimate includes the key, URI copy and cache value wrapper.
Readers can keep objects alive after eviction. The footer retains the memory
pool of the reader or preload operation that parsed it until the last reference
to the footer is released.

For direct file access, call ``CachedReaderBuilder::WithCache()`` and then
``PreloadCache(uri, input_supplier)`` to populate the footer and every available
page index, including nested columns. Use the URI returned by the query
stream's ``GetUri()``. A full hit skips the supplier. A partial or cold load
uses one dedicated stream for all misses.

.. code-block:: cpp

   auto supplier = [fs](const std::string& uri)
       -> paimon::Result<std::shared_ptr<paimon::InputStream>> {
       PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<paimon::InputStream> input, fs->Open(uri));
       return input;
   };
   PAIMON_RETURN_NOT_OK(builder->WithCache(cache)->PreloadCache(uri, supplier));

Each entry is evicted independently. Preloading can succeed even if the cache
cannot retain all entries. If loading fails, previously loaded entries remain
eligible for reuse on retry.

Routing a shared cache
----------------------

.. code-block:: cpp

   class RoutingCache : public paimon::Cache {
    public:
     RoutingCache(std::shared_ptr<paimon::Cache> default_cache,
                  std::shared_ptr<paimon::Cache> parquet_metadata_cache)
         : default_cache_(std::move(default_cache)),
           parquet_metadata_cache_(std::move(parquet_metadata_cache)) {}

     paimon::Result<std::shared_ptr<paimon::CacheValue>> Get(
         const std::shared_ptr<paimon::CacheKey>& key,
         std::function<paimon::Result<std::shared_ptr<paimon::CacheValue>>(
             const std::shared_ptr<paimon::CacheKey>&)> supplier) override {
       return Select(key)->Get(key, std::move(supplier));
     }

     // Put(), Invalidate(), InvalidateAll(), and Size() route in the same way.

    private:
     std::shared_ptr<paimon::Cache> Select(
         const std::shared_ptr<paimon::CacheKey>& key) const {
       return key && key->GetKind() == paimon::CacheKind::DATA_FILE_FOOTER
                  ? parquet_metadata_cache_
                  : default_cache_;
     }

     std::shared_ptr<paimon::Cache> default_cache_;
     std::shared_ptr<paimon::Cache> parquet_metadata_cache_;
   };

   auto cache = std::make_shared<RoutingCache>(
       std::make_shared<MyDefaultCache>(),
       std::make_shared<MyParquetMetadataCache>());

   paimon::ScanContextBuilder scan_builder(table_path);
   scan_builder.WithCache(cache);

   paimon::ReadContextBuilder read_builder(table_path);
   read_builder.WithCache(cache);

Passing ``nullptr`` or omitting ``WithCache()`` leaves Parquet metadata caching
disabled. If a file URI cannot be obtained, Paimon C++ also bypasses the cache
and opens the Parquet file normally.

Reader-Local Page Indexes
-------------------------

Set ``parquet.read.enable-offset-index-cache=true`` to reuse parsed OffsetIndex
objects during bitmap trimming, page-range planning and filtered decoding within
one file reader. The option defaults to ``false``; it does not require
``WithCache()``. Enable it only after measuring the CPU/memory trade-off for the
workload, especially when projecting many columns.

With a shared metadata cache, enabling the local cache retains references to
the complete offset index vectors for up to 1,024 row groups, even after shared
cache eviction.

Without a shared cache, Arrow buffers the contiguous offset index range
spanning the projected physical columns. Changing the projection discards
these row-group readers. The optional local cache retains parsed offsets only
for accessed columns. Predicate filtering uses separate readers restricted
to the predicate columns.

Parsed page locations require approximately
``retained row groups x retained columns x pages per column x sizeof(PageLocation)``
bytes, plus vector, map and object overhead. Without a shared cache, the reader
also retains Arrow's serialized index buffers.
For example, with a 24-byte ``PageLocation``, 1,024 retained row groups, 10 retained
columns and 1,000 pages per column require about 234 MiB for page locations alone.
There is no fixed byte upper bound; memory scales with the file's index sizes.

This is independent of ``ReadAheadCache`` and its per-file ``FileBlockCache``,
which reuse bytes rather than parsed objects. That block cache survives resets
of the prefetch plan, but does not provide reuse across independent file-cache
lifetimes. This optimization introduces no data-cache option or shared data cache.

With both parsed-index caches disabled, Arrow can reuse buffered bytes but
decodes the index again on each ``GetOffsetIndex`` call.

Future Optimizations
--------------------

- Add hit, miss, bypass, and eviction metrics for Parquet metadata cache.
- Add single-flight loading for high-concurrency misses on the same Parquet
  file.
