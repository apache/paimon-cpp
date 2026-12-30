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

===========
File Format
===========

.. _cpp-api-file-format:

Interface
=========

.. doxygenclass:: paimon::FileFormat
   :members:
   :undoc-members:

.. doxygenclass:: paimon::FormatWriter
   :members:
   :undoc-members:

.. doxygenclass:: paimon::WriterBuilder
   :members:
   :undoc-members:

.. doxygenclass:: paimon::FileBatchReader
   :members:
   :undoc-members:

.. doxygenclass:: paimon::RowGroupFilter
   :members:
   :undoc-members:

.. doxygenclass:: paimon::ReaderBuilder
   :members:
   :undoc-members:

.. doxygenclass:: paimon::RowGroupFilterReaderBuilder
   :members:
   :undoc-members:

.. doxygenclass:: paimon::CachedReaderBuilder
   :members:
   :undoc-members:

.. doxygenclass:: paimon::FileFormatFactory
   :members:
   :undoc-members:

.. doxygenclass:: paimon::FormatStatsExtractor
   :members:
   :undoc-members:

.. doxygenclass:: paimon::WrittenFileStatsProvider
   :members:
   :undoc-members:

Reader Metadata Cache
=====================

Parquet and Vortex implement ``CachedReaderBuilder``. When using the file format
API directly, cast the result of ``CreateReaderBuilder()`` to
``CachedReaderBuilder*`` before calling ``WithCache()``. The table read path
forwards the cache from the read context automatically.

Call ``PreloadCache(uri, input_supplier)`` to warm all available fixed metadata.
The returned ``Status`` reports loading errors. On a miss, the builder calls
``input_supplier(uri)`` once to open a dedicated stream. A full hit skips
the supplier.

Use the same URI that ``InputStream::GetUri()`` returns during ``Build()``.
It must uniquely identify immutable content. If a filesystem omits the bucket
from its URI, isolate caches for buckets with overlapping paths. Without a
cache or a usable URI, ``Build()`` keeps the normal read path, including lazy
loading of Vortex zone maps.

Both formats use ``CacheKind::DATA_FILE_FOOTER`` and manage their own keys.
Custom caches must preserve object types and lifetimes. Cache capacity and
eviction determine how long each entry stays available.

* Parquet caches the parsed footer during ``Build()``. Each row group has up to
  two entries, one for all parsed column indexes and one for all parsed offset
  indexes. Queries load each type on first use. Explicit preloading populates
  both types wherever present across all row groups.
* Vortex stores one in-process metadata object at position -1. It contains the
  schema, row count, parsed footer, file statistics, segment locations, layout
  tree, chunk offsets and available zone statistics. The cache estimates its
  size in bytes from the serialized footer region and distinct zone statistics
  segments. Resident memory can differ from this estimate.

Each Vortex reader owns its input, layout readers and scan state. Dictionary
values and codes stay out of the shared metadata cache. Evicting an entry
leaves existing readers usable.


.. _cpp-api-vortex-read-options:

Vortex Read Options
===================

Pass Vortex read options through ``ReadContextBuilder::AddOption`` at runtime.
Read options override table options for each key; a key absent from both uses
its default. Changes take effect when a new reader is created and do not change
existing readers.

Predicate Pushdown
------------------

Supported Predicates
~~~~~~~~~~~~~~~~~~~~

Vortex can push down comparisons (``=``, ``<>``, ``<``, ``<=``, ``>``, ``>=``),
``IN``, ``NOT IN``, ``IS NULL`` and ``IS NOT NULL`` on top-level columns.

For ``AND``, Vortex can push down any eligible child. For ``OR``, every branch
must provide a filter that Vortex can evaluate. For example, Vortex can use
``A OR C`` to filter candidates for ``(A AND B) OR C`` when only ``A`` and ``C``
are eligible for pushdown.

Type Restrictions
~~~~~~~~~~~~~~~~~

The following rules apply to comparisons, ``IN`` and ``NOT IN``. Vortex can still
push down ``IS NULL`` and ``IS NOT NULL`` on these columns.

- Vortex skips pushdown for ``FLOAT`` and ``DOUBLE`` even when the literals
  are finite because Vortex and Paimon order NaN values differently.
- Vortex skips pushdown for ``TIME``.
- Timestamp literals must convert exactly to the file's timestamp unit without
  overflow and stay within the supported native range. The stored timezone
  must be empty or exactly ``UTC``, regardless of the reader's timezone.
- For ``DECIMAL``, the table and file columns must have the same precision and
  scale. ``TableRead`` requires the literal's scale to match the table column's
  scale. The literal's declared precision may differ, but its unscaled value
  must fit the column's precision. Vortex uses the file column's precision
  and scale with that unscaled value.

IN / NOT IN Pushdown Limit
~~~~~~~~~~~~~~~~~~~~~~~~~~

``vortex.read.in-pushdown.max-values`` limits the number of entries in each
``IN`` or ``NOT IN`` list eligible for pushdown. The default is ``32``. The option
accepts decimal integers from ``0`` to ``4294967295`` (``UINT32_MAX``).
Setting it to ``0`` disables only ``IN`` and ``NOT IN`` pushdown.

Duplicates count toward the limit. If a list exceeds the limit, Vortex skips
pushdown for that predicate. It never truncates the list. The query engine
can deduplicate values or combine consecutive integers into ranges before
building the predicate.

``TableRead`` rejects empty lists and lists containing ``NULL``.

For example, with a limit of ``2``, Vortex can push down ``id IN (1, 2)``
for an ``INT`` column but skips ``id IN (1, 2, 3)``. For a ``FLOAT`` column,
neither predicate is eligible at any limit.

Use the following setting to allow up to 128 entries per list.

.. code-block:: cpp

    read_context_builder.AddOption("vortex.read.in-pushdown.max-values", "128");

Residual Filtering
~~~~~~~~~~~~~~~~~~

``vortex.read.row-filter-enabled`` defaults to ``true``. Set it to ``false`` to
use pushed predicates only for statistics pruning. The reader applies bitmap
selection and returns candidate rows from the remaining blocks.

A pushed-down filter can return rows that satisfy only part of the predicate.
For exact results, call ``read_context_builder.EnablePredicateFilter(true)``
before creating the ``TableRead``, or evaluate the full predicate in the caller.

Bitmap Selection
----------------

The reader passes a Roaring bitmap of selected file positions to Vortex.
Vortex can apply the bitmap and a predicate in the same scan. The bitmap
selects exact positions even when the predicate requires residual filtering.

``FileBatchReader::GetPreviousBatchFileRowId`` returns the original file position
of a row in the last batch. If the file already has a top-level ``_row_idx``
column, the reader preserves it and chooses a different name for the hidden
row index. Both predicate pushdown and bitmap selection remain available.

Column Projection
-----------------

Vortex projects top-level columns. If a query requests only ``address.city``
from a ``ROW`` column, Vortex reads the entire ``address`` column and Paimon
removes the unrequested fields before returning the batch.

Batch Splitting
---------------

The Vortex reader applies ``read.batch-size`` before decoding. It decodes each
row window using 64-bit offsets for top-level string and binary columns, then
splits the window as needed to keep each such column within ``INT32_MAX`` bytes
per output batch. The returned Arrow types remain ``Utf8`` and ``Binary``.

The byte limit applies to output batches. A decoded window can use more memory,
so reduce ``read.batch-size`` when reading large values. A single oversized
value or a nested offset overflow returns an error.

I/O Coalescing
--------------

``vortex.read.io-coalesce.max-gap`` and ``vortex.read.io-coalesce.max-size``
accept decimal byte counts without unit suffixes, up to
``9223372036854775807`` (``INT64_MAX``). Their defaults are ``1048576``
(1 MiB) and ``16777216`` (16 MiB), respectively. ``max-gap`` must be non-negative,
``max-size`` must be positive, and ``max-gap`` must not exceed ``max-size``.
The limits are validated when the reader opens its data source.

``max-size`` is a threshold for merging requested ranges. An individual original
request may exceed it, so it does not impose a hard read-size or memory limit.
For example, configure a 64 KiB gap and a 4 MiB merging threshold:

.. code-block:: cpp

    read_context_builder.AddOption("vortex.read.io-coalesce.max-gap", "65536");
    read_context_builder.AddOption("vortex.read.io-coalesce.max-size", "4194304");

Vortex Write Options
====================

The table option ``vortex.write.edition`` selects the file format edition for new
files. The default, ``core2025.10.0``, keeps them readable by the Vortex versions
used in earlier Paimon releases. Upgrade all readers before selecting a newer
edition such as ``core2026.08.3``.

Replace ``<field>`` with the exact top-level field name, including any dots.
The writer skips options for fields absent from the file schema.

* ``vortex.write.column.<field>.compression`` accepts ``zstd`` or ``none``
  (case-insensitive). Omit it for adaptive encoding. Zstd uses
  ``file.compression.zstd-level`` (default 1).
* ``vortex.write.column.<field>.row-block-size`` sets the number of rows per
  block for zone statistics (positive integer, default 8192).
* ``vortex.write.column.<field>.zone-statistics-enabled`` defaults to ``true``.
  Set it to ``false`` to omit the column's zone statistics used for block pruning.
* ``vortex.write.column.<field>.file-statistics-enabled`` defaults to ``true``.
  Set it to ``false`` to skip computing the column's footer statistics for
  file pruning. This setting leaves zone statistics unchanged.
* ``vortex.write.column.<field>.data-block-target-bytes`` sets the target
  uncompressed block size (positive byte count or size such as ``64 kb``, default 1 MiB).

Vortex Timestamp Storage
========================

For newly written ``TIMESTAMP_LTZ`` fields, the writer normalizes non-empty
timezone metadata to ``UTC``, including timestamps nested in supported struct,
list and fixed-size-list types. Epoch values and timestamp units are unchanged;
the represented instants are not shifted. Timestamp fields without a timezone
retain empty timezone metadata. This changes the observable stored file schema;
existing files are not rewritten. Value predicates on existing timestamp fields
with other stored timezone labels follow the fallback rules above.
