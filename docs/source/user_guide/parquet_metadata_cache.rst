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

Each index belongs to one physical leaf column in one row group. Predicate
filters and projected reads share the same entries even when Arrow groups
their storage reads differently. For projected reads with a shared cache, Arrow
limits the offset index range to the span of the projected physical columns.
Each reader owns its stream, read settings and page index readers. Data pages
and dictionary values stay out of this cache.

Configuration
-------------

Parquet metadata caching is disabled by default. Embedding applications that
need it can provide a custom ``Cache`` implementation and inject it through
``ScanContextBuilder`` or ``ReadContextBuilder``. Parquet reader builders
receive the cache from the read context and create cache keys with
``CacheKind::DATA_FILE_FOOTER`` internally.

The footer key uses the file URI with position and length both set to ``-1``.
Each index key uses its own offset and length from the footer. Custom caches
must preserve the type and lifetime of the parsed objects. The cache estimates
each entry's size in bytes. For the footer, it counts the encoded size and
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

When a shared metadata cache is enabled, the local cache can retain references
to its parsed offset indexes to avoid repeat lookups. The local cache also
works without a shared cache. It retains up to 1,024 row-group readers.
Restricted predicate index readers remain separate so their column hints do
not restrict later projected-column reads.

Parsed page locations require approximately
``retained row groups x accessed columns x pages per column x sizeof(PageLocation)``
bytes, plus vector/map/object overhead, in addition to serialized index buffers.
For example, with a 24-byte ``PageLocation``, 1,024 retained row groups, 10 accessed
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
