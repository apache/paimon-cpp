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

.. doxygenclass:: paimon::ReaderBuilder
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


.. _cpp-api-vortex-read-options:

Vortex Read Options
===================

Pass Vortex read options through ``ReadContextBuilder::AddOption`` at runtime.
Read options override table options for each key; a key absent from both uses
its default. Changes take effect when a new reader is created and do not change
existing readers.

Predicate Pushdown
------------------

``vortex.read.in-pushdown.max-values`` sets the maximum list length eligible for
native IN/NOT IN pushdown. It accepts a decimal integer from ``0`` to
``4294967295`` (``UINT32_MAX``), with a default of ``32``. Negative, malformed or
out-of-range values are rejected. The limit applies independently to each IN or
NOT IN predicate and counts the original list entries, including duplicates.

A positive value permits lists of up to that length, subject to type and value
safety checks. ``0`` disables only IN/NOT IN pushdown. A list exceeding the limit
is not pushed down and is never truncated. Vortex also skips native pushdown for
empty IN/NOT IN lists. ``TableRead`` rejects IN/NOT IN predicates containing a
``NULL`` literal during predicate validation.

An ``AND`` expression can push down its eligible children. An ``OR`` expression
can be pushed down when each direct child yields a native candidate expression.
For example, Vortex can use ``A OR C`` as a candidate filter for
``(A AND B) OR C`` when ``A`` and ``C`` are eligible and ``B`` requires residual
filtering.

Increasing the membership limit does not bypass these fallback conditions:

- ``FLOAT``/``DOUBLE`` comparisons and IN/NOT IN are not pushed down, including
  predicates with finite constants, because native NaN ordering differs from
  Paimon's comparisons.
- Timestamp constants must convert to the file's timestamp unit without precision
  loss or integer overflow and remain within the supported native temporal range.
  This checks the predicate constant; stored values are not truncated.
- Timestamp value predicates require an empty stored timezone or the exact
  timezone label ``UTC``. Other stored labels fall back, independently of the
  timezone requested by the reader.
- Decimal constants must normalize to the file's precision and scale without
  rounding or overflow.

``IS NULL`` and ``IS NOT NULL`` remain eligible for floating-point and timestamp
fields. If the file contains a top-level user column named ``_row_idx``, however,
the reader disables all native predicate filtering, even when that column is not
projected. Projection and bitmap selection remain available.

The Vortex adapter does not deduplicate lists or compress consecutive integer
values into ranges. The query engine is responsible for these optimizations.
To allow up to 128 entries per IN/NOT IN predicate:

.. code-block:: cpp

    read_context_builder.AddOption("vortex.read.in-pushdown.max-values", "128");

Native pushdown may return candidate rows requiring further filtering. For exact
results, retain the full residual predicate: enable ``EnablePredicateFilter(true)``
with ``TableRead``, or apply equivalent filtering in the caller. This also applies
when an IN/NOT IN predicate exceeds the configured limit.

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

Vortex Timestamp Storage
========================

For newly written ``TIMESTAMP_LTZ`` fields, the writer normalizes non-empty
timezone metadata to ``UTC``, including timestamps nested in supported struct,
list and fixed-size-list types. Epoch values and timestamp units are unchanged;
the represented instants are not shifted. Timestamp fields without a timezone
retain empty timezone metadata. This changes the observable stored file schema;
existing files are not rewritten. Value predicates on existing timestamp fields
with other stored timezone labels follow the fallback rules above.

.. _cpp-api-nimble-file-format:

Nimble File Format
==================

``file.format=nimble`` reads and writes Nimble files with a native C++
implementation built with ``-DPAIMON_ENABLE_NIMBLE=ON``. Files follow the layout
of the reference implementation: stripes of chunked streams, raw-layout stripe
groups, FlatBuffers metadata sections, a 20-byte postscript with an ``XXH3_64``
checksum, which the reader checks the type of when it opens a file but does not
verify, and chunk statistics (``columnar.chunk.stats.v2``) with per-stripe null
counts and minimum and maximum values.

Encodings
---------

The reader decodes the Trivial, Constant, MainlyConstant, RLE, Dictionary,
FixedBitWidth, Varint, Delta, Nullable, Sentinel, SparseBool, Prefix and ALP
encodings, uncompressed, zstd or LZ4 compressed, and both the raw and
stream-major stripe group layouts. In the stream-major layout, the list of
stripes a sparse stream has data in must use one of these encodings: a list the
reference writer encodes as EliasFano fails with ``NotImplemented``.

The writer selects among Constant, Trivial, FixedBitWidth, Varint (for 4- and
8-byte integers), RLE, Dictionary, MainlyConstant and SparseBool by estimated
size weighted by the read factors of the reference writer's default selection,
which favor Trivial (0.7) and FixedBitWidth (0.9) over the others (1.0), and
encodes the arrays nested in them, such as run lengths and dictionary indices,
with Constant, Trivial, FixedBitWidth or, for bools, SparseBool. It wraps nullable chunks in the
Nullable encoding, and compresses payloads with the ``file.compression`` codec
(``none``, ``zstd`` or ``lz4``) when that saves space, leaving payloads under
25 bytes for zstd or 12 bytes for LZ4 uncompressed like the reference writer.

Types
-----

Supported types are BOOLEAN, TINYINT, SMALLINT, INT, BIGINT, FLOAT, DOUBLE,
STRING, BINARY, DATE, TIME, TIMESTAMP and TIMESTAMP_LTZ (stored as microseconds
plus sub-microsecond nanoseconds, like the reference writer), DECIMAL with
precision up to 18 (stored as the int64 unscaled value, like short decimals),
ARRAY, MAP and ROW. Other types are rejected when the writer is created.

The writer also stores the Arrow schema in the ``columnar.metadata`` section, so
logical types, nullability and field metadata survive a round trip. Files
without it, such as files written by other writers, are read with types inferred
from the Nimble schema, which records only physical types: DATE and TIME read as
integers, DECIMAL as its int64 unscaled value, and timestamps as ``NANO``. A
format table declaring DATE, TIME or DECIMAL columns therefore rejects such a
file when it checks the file types. A timestamp is decoded in the unit the read
schema asks for, flooring a coarser one, so a microsecond column reads such a
file too.

Fields of the stored Arrow schema are matched by name to the Nimble schema at
every level, so values, pruning and statistics follow the field names even when
the stored schema lists them in another order. For the same reason the writer
rejects, when it is created, a schema that repeats a field name within a ROW at
any level, top-level fields included, since the reader could not open the file.

The writer accepts batches that start at a non-zero offset, such as slices of a
larger batch, but not rows marked null at the top level. It buffers the values
of the open stripe, booleans and validity as bitmaps, in the memory pool passed
to ``WithMemoryPool()``; the scratch memory of encoding a stripe and its encoded
chunks, held until the stripe is written, are not counted in that pool yet.

Predicate Pushdown and Selection
--------------------------------

The file stores statistics per chunk of every stream, but the reader prunes
whole stripes: like Parquet row groups, it drops stripes without selected rows
and stripes whose chunk statistics, merged over each stripe, rule out the
pushed-down predicate when the read schema is set. Chunk statistics are loaded a
statistics group at a time, for the stripes the selection leaves, so a selective
read of a large file does not parse the statistics of stripes it drops. Unlike
Parquet, it has no page-level pruning by predicate yet, and does not skip chunks
within a stripe by their statistics as the reference reader can.

Only files with chunk statistics are pruned: the Paimon writer always writes
them, also for stripes in which every column is null and no stream is written,
so their null counts read back as written, but the reference writer only when
``enableChunkStats`` is set, which it is not by default. A stripe without chunk
statistics has unknown null counts, unlike one whose statistics record no stream
for a column, which means every row of it is null. ``IS NULL`` and
``IS NOT NULL`` prune by null counts alone, so they prune columns without
bounds, such as BINARY ones, too.

Predicate fields are resolved by name in the file schema; conjuncts on fields
the file lacks are ignored. Pushdown only returns candidate rows: a stripe that
may match is returned whole, so the predicate must still be applied to the rows
read.

Statistics follow the Paimon ordering of floating point values (``-0.0`` before
``+0.0``, ``NaN`` after every number): a chunk holding ``NaN`` records no
bounds, and null counts missing from older files are unknown, so neither prunes
a stripe. Timestamp bounds are floored to the unit a column is read in, like its
values.

Chunk statistics are used for a column only when they cover its rows in the
stripe: a stream must hold a row for every row the root nulls stream does not
mark null and count no more nulls than rows. Statistics that disagree with the
stripe, or whose coverage cannot be confirmed because the root null count is
unknown, leave the column's null count and bounds unknown, so the stripe is
kept; streams that disagree are logged at DEBUG with the file URI, the stripe
and the stream. Chunk statistics the reader cannot decode, such as ones in an
unsupported encoding, stop pruning from the stripe they were needed for on,
keeping it and every later stripe while stripes already ruled out stay skipped;
this, or a file without chunk statistics, is logged at DEBUG once per reader,
with its URI, the statistics version tried, the stripe and the reason. An I/O
error reading them fails the read.

Selection bitmaps are applied precisely: boolean, fixed-width number and string
columns decode only the selected rows, not decoding the chunks that hold none,
while timestamp and nested columns decode the whole stripe before the selected
rows are taken. Reading only the selected rows depends on the encoding of a
chunk as well: Trivial, Constant, FixedBitWidth and Dictionary arrays, also
under Nullable, are read at the selected rows alone, while RLE, MainlyConstant,
SparseBool, Varint, Delta, Prefix, ALP and Sentinel arrays decode the whole
chunk before the selected rows are taken.

I/O
---

A stripe's projected streams are read together: streams up to 512 KiB apart,
like the reference reader, are merged into one read until it would exceed
32 MiB, Parquet's range size limit, where the next read starts. 32 MiB is only
the threshold for merging: a single stream larger than that is still read in one
piece. A projected struct reads its own nulls stream and the streams of the
fields the read schema names, at every level, also inside lists and maps, like
Parquet's leaf columns and the reference reader's streams.

The reader reads the last 64 KiB of a file when it opens it, like Parquet's
default footer read rather than the 8 MiB the reference reader reads, extended
in one more read to the metadata sections that end the file when they lie
further back (up to 8 MiB), and serves later reads from those bytes, so a small
file is read once while a selective read of a large file fetches little more
than the stripes it keeps.

The reader also supports prefetch reads, with stripes as the read ranges it
seeks to and the byte ranges of the projected streams of every stripe left after
filtering as the ranges to pre-buffer, so the shared prefetch cache covers all
the parallel readers of a file. A read that fails, such as on a transient I/O
error, can be retried from the same stripe.

File Statistics
---------------

The writer records chunk statistics v2 and the file's raw size in
``columnar.stats``, like the reference writer with ``enableChunkStats`` set and
``enableVectorizedStats`` cleared, rather than the ``columnar.vectorized_stats``
section it records by default.

File statistics are extracted without decoding data streams, though the file
tail read at open may hold data. They come from the chunk statistics v2 when the
file has them, which Paimon always writes, for every column they cover in every
stripe under the rules above. A column they leave uncovered, as when a writer
records chunk statistics for some stripe groups only, which the reference writer
can, takes its statistics from the ``columnar.vectorized_stats`` section when
the file has a usable one, and is unknown otherwise.

Files without chunk statistics v2 take theirs from the
``columnar.vectorized_stats`` section, the file statistics the reference writer
records by default, whose layout follows the reference sources at commit
``01ae5d75e``: one entry per node of the engine type of the Nimble schema, the
type the reference reader reads it as, in pre-order. The reference writer
records no bounds for BOOLEAN and TIMESTAMP columns, for floating point columns
holding ``NaN``, or for strings longer than its length limit (64 bytes by
default), so these bounds stay unknown. Floating point bounds are widened over
both zeros as above.

A section that disagrees with the schema or the row count, uses a version or
encoding the reader lacks, or belongs to a schema whose layout is unknown, such
as a hybrid flat map, falls back to the chunk statistics v1, which hold only
null counts, or to unknown statistics, and is logged at DEBUG with the file URI
and the reason. Vectorized statistics cover the whole file, so they do not prune
stripes when reading.

Metrics
-------

The reader reports these metrics from its creation, and the writer
``nimble.write.record.count``, named like the Parquet ones:

* ``nimble.read.stripes.total`` and ``nimble.read.stripes.after-filter``: the
  stripes of the reader's read ranges, before and after the selection bitmap and
  chunk statistics.
* ``nimble.read.rows``: the rows returned.
* ``nimble.read.stripe-rows-read``: the rows of the stripes read, before the
  selection bitmap drops rows; columns that decode only the selected rows decode
  fewer.
* ``nimble.read.batch-count``: the batches returned.
* ``nimble.read.storage-read-bytes``: the bytes the reader's input stream
  returns, metadata included.

The stripe counters cover the stripes of the reader's read ranges, so when the
prefetch reader sums the counters of the parallel readers of a file, which split
its stripes, each stripe counts once. The prefetch reader drops the stripes a
selection bitmap leaves no row in before splitting the rest, and the one reader
it asks for the file's read ranges before splitting them counts those, also when
the bitmap selects no row at all, so ``nimble.read.stripes.total`` stays the
file's count at any parallelism; rows and batches count what each reader
returns.

Like Parquet's, the storage bytes are counted as each read returns, so the bytes
of a read that comes up short and then fails count too, and so does a read the
prefetch cache serves; the I/O done on storage under prefetch is
``io.read.physical-bytes`` plus ``io.async.physical-bytes``.

Unsupported Features
--------------------

Flat maps, arrays with offsets, sliding-window layouts, cluster indexes and
encodings other than those above, such as SharedDictionary, Slice, EliasFano and
the experimental encodings, are not supported yet. A column using an unsupported
encoding cannot be read, and the error names the encoding, and a file whose
schema holds an unsupported type, such as a flat map, fails when it is opened
even if that column is not projected.

Decoding errors name the stripe and every field down to the one that failed,
with its stream. Errors opening a file or reading its statistics name the file
URI and the metadata section that failed, such as ``postscript``, ``footer``,
``columnar.schema`` or a chunk statistics group, and for chunk statistics bounds
the stream they belong to.

Compared with Parquet and with the reference reader and writer, which are part
of Velox, the implementation has these gaps:

- Pruning is by stripe only. Parquet also prunes pages within a row group by its
  page index, and the reference reader can skip chunks within a stripe by their
  chunk statistics; here a stripe that may match is read and decoded whole,
  apart from the selected-row decoding above.
- DECIMAL above precision 18, VECTOR and Arrow dictionary arrays are rejected by
  the writer, while Parquet writes them.
- The writer records no ``columnar.vectorized_stats`` section, the file
  statistics the reference writer records by default: a reader that takes file
  statistics from that section finds none in a Paimon file, whose chunk
  statistics hold them instead.
- Of the reference format, sparse stream-major lists encoded as EliasFano, flat
  maps, cluster indexes and the other layouts and encodings listed above cannot
  be read, and the stream checksums the reference writer can record are not
  verified, nor is the postscript checksum.
- Interoperability with the reference implementation is covered by tests built
  from its documented layouts, not by files exchanged with Velox in either
  direction.

See :doc:`../examples/benchmark` for the Nimble format benchmark.

Nimble Write Options
====================

The writer is tuned by these table options:

* ``nimble.write.stripe-size``: the buffered size at which a stripe is written,
  counting a byte per boolean and per validity flag once a stream has nulls,
  like the reference writer. Defaults to ``file.block-size`` when set, otherwise
  ``64 mb``, the ORC stripe size, rather than the reference writer's 256 MiB, as
  the open stripe is buffered in memory.
* ``nimble.write.stripe-max-rows``: the largest number of rows in a stripe.
  Defaults to ``1073741824``.
* ``nimble.write.compression-accept-ratio``: a compressed payload is kept only
  when it is at most this fraction of its uncompressed size. Defaults to
  ``0.98``, like the reference writer.
