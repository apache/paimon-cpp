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

================
Benchmark Usage
================

Paimon C++ provides Google Benchmark based cases at two levels:

``paimon-read-write-benchmark``
   Table-level cases for append-table write/read and primary-key table write/MOR
   read paths.

``paimon-parquet-format-benchmark``
   Format-level cases that drive the Parquet writer and reader directly, without
   catalog lookup, split planning, merge/sort or commit.

Benchmarks are disabled by default.

Build
=====

Enable benchmarks when configuring CMake::

   cmake -S . -B build -DPAIMON_BUILD_BENCHMARKS=ON
   cmake --build build --target paimon-read-write-benchmark
   cmake --build build --target paimon-parquet-format-benchmark

The Nimble format benchmark also needs the Nimble format::

   cmake -S . -B build -DPAIMON_BUILD_BENCHMARKS=ON -DPAIMON_ENABLE_NIMBLE=ON
   cmake --build build --target paimon-nimble-format-benchmark

Run all benchmark cases through CTest::

   cmake --build build --target benchmark

Table-level Custom Options
==========================

``paimon-read-write-benchmark`` accepts Google Benchmark options plus the Paimon
specific options below:

``--paimon_source_data_file=<path>``
   Source data file used to build benchmark data. Currently Parquet source files
   are supported.

``--paimon_source_table_path=<path>``
   Read directly from an existing table path for ``BM_Read`` and ``BM_MOR_Read``.
   When set, the source loading and pre-write stage are skipped.

``--paimon_pk_columns=<col1,col2,...>``
   Primary key columns for ``BM_PK_Write`` and ``BM_MOR_Read``. These cases
   explicitly use ``bucket=1`` because benchmark batches are written to bucket 0.

``--paimon_option=<key1>:<value1>;<key2>:<value2>``
   Repeatable table options passed through to Paimon. The default table file
   format is ``parquet``. Benchmark output supports ``parquet``, ``orc`` when
   built with ``PAIMON_ENABLE_ORC=ON`` and ``nimble`` when built with
   ``PAIMON_ENABLE_NIMBLE=ON``; use ``--paimon_option file.format:parquet``,
   ``--paimon_option file.format:orc`` or
   ``--paimon_option file.format:nimble`` to select one. For ``BM_PK_Write`` and
   ``BM_MOR_Read``, ``bucket`` is forced to ``1``. Every source batch is written
   to bucket 0, so an append table with a fixed ``bucket`` supports ``1`` only.

A case whose required option is not set is skipped. A ``file.format`` this build
lacks fails every case, even without a source file, and makes the process exit
non-zero, as does a case that fails while it runs.

Examples
========

Append table write::

   paimon-read-write-benchmark \
       --paimon_source_data_file /path/data.parquet \
       --benchmark_filter=BM_Write

Append table read with four prefetch workers::

   paimon-read-write-benchmark \
       --paimon_source_data_file /path/data.parquet \
       --benchmark_filter=BM_Read/4

Primary-key table write::

   paimon-read-write-benchmark \
       --paimon_source_data_file /path/data.parquet \
       --paimon_pk_columns=id \
       --benchmark_filter=BM_PK_Write

MOR read from an existing table::

   paimon-read-write-benchmark \
       --paimon_source_table_path /path/table \
       --paimon_pk_columns=id \
       --benchmark_filter=BM_MOR_Read/4

Parquet Format Benchmark
========================

``paimon-parquet-format-benchmark`` takes only Google Benchmark options. It
generates its own data and writes it to a temporary directory, so it needs no
source file or table.

Two things shape how the results should be read:

- Every axis is swept on its own rather than as a combined matrix, so each
  case answers one question and a change can be attributed to it.
- Writes go through the local FileSystem into a temporary directory, so
  absolute numbers carry the cost of that path. Comparisons are meaningful
  only under the same environment and methodology - the same machine, build
  configuration and options - which is what makes a before/after comparison
  useful.

Writer cases (``BM_ParquetWrite_*``) cover flat primitives, ``VARCHAR`` at low /
medium / high cardinality with and without file-level dictionary encoding,
already dictionary-encoded ``VARCHAR`` / ``INTEGER`` input arrays against their
flat equivalents, ``DECIMAL`` at precision 9 / 18 / 38, nested ``STRUCT`` /
``LIST`` / ``VECTOR`` / ``MAP``, null density from 0 to 100 percent, rows per
``AddBatch`` call, column count at a fixed row count, row group size, the
writer memory threshold that triggers a byte-based row-group flush, and the
codecs Parquet accepts - ``none``, ``snappy``, ``gzip``, ``brotli``, ``zstd``,
``lz4_raw`` and ``lz4_hadoop``. Note that ``lz4`` is deliberately not among
them: it resolves to Arrow's ``LZ4_FRAME``, which
``parquet::IsCodecSupported`` rejects.

The two dictionary axes are different questions. ``BM_ParquetWrite_String`` and
``BM_ParquetWrite_StringNoDictionary`` vary whether the *file* is dictionary
encoded; ``BM_ParquetWrite_Dictionary*`` vary whether the *input array* already
is, which is what decides whether Arrow can pass indices through to Parquet or
has to materialize them first.

Three of those cases form one comparison, at the same cardinality and over the
same logical column: ``BM_ParquetWrite_String`` writes it flat,
``BM_ParquetWrite_DictionaryStringIntoStringSchema`` writes it as one dictionary
forwarded through the whole file, and
``BM_ParquetWrite_ChangingDictionaryStringIntoStringSchema`` gives every batch
its own dictionary - a rotation of the same values, with the indices shifted the
other way, so the data is unchanged and only the dictionary object differs. A
Parquet column chunk holds one dictionary, so the third case makes the writer
fall back to plain encoding partway through the row group. Reading the second
against the first is what forwarding an encoding buys; the third against the
second is what that fallback costs in time; the third against the first is the
output size a rewrite that materialized and rebuilt would have produced.

These are format-writer microbenchmarks: they measure ``AddBatch`` against a
Parquet file, not a compaction. The compaction time, CPU and peak memory of
``parquet.read.enable-dictionary-passthrough`` on a real table have to be
measured on that table - see the "Dictionary Passthrough" section of
:doc:`../user_guide/compaction`.

Reader cases (``BM_ParquetRead_*``) cover full scan, single-column projection,
predicate-filtered reads at varying selectivity with page-index filtering on and
off, skip-heavy reads driven by a strided selection bitmap, null density,
``DECIMAL`` at precision 9 / 18 / 38, ``DOUBLE``, dictionary-encoded against
plain-encoded files, rows per ``NextBatch`` call, and nested column reads.

Every case reports ``ns_per_row`` next to ``bytes_per_row`` - ``file_bytes`` for
writes, ``read_bytes`` for reads - so a change that trades CPU for size is
visible in both directions. Read cases additionally report ``rows_read``,
``batches``, and ``row_groups`` / ``row_groups_after_filter`` from the reader's
own metrics.

Read cases also report ``first_batch_ns``, the mean time from opening the file
through returning the first batch, including metadata, schema setup and
pre-buffering. ``peak_arrow_memory_bytes`` is the maximum tracked Arrow
allocation across iterations, including pre-buffered data and decoder state. It
excludes fixture generation and allocations outside the reader's Arrow pool, so
it is not a process-wide memory measurement. Returned batches are released as
they are consumed.

Compare filtered cases on ``ns_per_input_row`` and ``bytes_per_input_row``, not
``ns_per_row`` and ``bytes_per_row``. The latter pair divides by the rows a case
actually materialized, so pruning shrinks numerator and denominator together and
they can rise even as the run gets faster; the ``_input_row`` pair divides by the
rows the file holds, which every setting shares.

``row_groups_after_filter`` counts row groups only. It does not show page-level
pruning: on the ordered ``id`` column both page-index settings usually keep the
same row groups, and the page-index gain shows up in ``rows_read``,
``read_bytes`` and ``ns_per_input_row`` instead.

A case that cannot run - an unsupported codec, a schema the reader rejects -
calls ``SkipWithError`` and makes the process exit non-zero, so ``ctest -L
benchmark`` fails instead of reporting a silent skip. Read cases also assert on
the number of rows they materialized, so a fixture that stopped producing rows
fails rather than looking fast.

Because the benchmark is only compiled under ``PAIMON_BUILD_BENCHMARKS``, the
format-layer assumptions it relies on are covered separately by
``paimon-parquet-format-benchmark-test``, which builds with the normal test
suite.

Each read case scans a file that is generated once on first use and reused for
the rest of the run, so a filtered run only pays to build the fixtures its own
cases need.

All Parquet writer cases::

   paimon-parquet-format-benchmark --benchmark_filter=BM_ParquetWrite

Page-index filtering at 1% selectivity, on and off - compare ``rows_read``,
``read_bytes`` and ``ns_per_input_row`` between the two::

   paimon-parquet-format-benchmark \
       --benchmark_filter='BM_ParquetRead_Filtered/keep_pct:1/'

Read batch size sweep, repeated for a stable comparison::

   paimon-parquet-format-benchmark \
       --benchmark_filter=BM_ParquetRead_BatchSize \
       --benchmark_repetitions=5 \
       --benchmark_report_aggregates_only=true

Page-filtered decoding with 64, 1024 and 4096 rows per batch, paired with
page-index filtering disabled. The predicate partially selects the first row
group; compare ``first_batch_ns`` and ``peak_arrow_memory_bytes`` across batch
sizes, and check ``read_bytes`` to distinguish decoding changes from page
pruning::

   paimon-parquet-format-benchmark \
       --benchmark_filter=BM_ParquetRead_FilteredBatchSize \
       --benchmark_repetitions=5 \
       --benchmark_report_aggregates_only=true

Null density on both sides, to see what definition levels cost::

   paimon-parquet-format-benchmark --benchmark_filter='Parquet(Write|Read)_Nulls'

Nimble Format Benchmark
=======================

``paimon-nimble-format-benchmark`` mirrors the Parquet one: writer cases
(``BM_NimbleWrite_*``) sweep value shapes, types, null density, batch size,
column count, stripe rows and size and the codec, and reader cases
(``BM_NimbleRead_*``) cover full scans, projections, nested fields, predicate
and selection-bitmap filtering, value shapes, codecs, batch size and a small
file. Read cases report ``input_rows`` (the rows of the file),
``stripe_rows_read`` (the rows of the stripes read), ``rows_read`` (the rows
returned), ``stripes_after_filter``, ``read_bytes``, ``first_batch_ns`` and
``peak_arrow_memory_bytes``.

Nimble returns exactly the rows a selection bitmap selects and decodes only
those rows of flat columns, but whole stripes of timestamp and nested columns.
``rows_read`` counts the rows returned on both sides - Parquet's sums the
lengths of the batches it returns - so compare it only with Parquet's
``rows_read``. ``stripe_rows_read`` has no Parquet counterpart: it counts every
row of a stripe Nimble keeps, whatever a selection bitmap leaves of it, so
compare decoding work by ``ns_per_input_row``. ``read_bytes`` records the bytes
each reader's input stream returns, metadata included, not the work of decoding
them; Nimble counts every read that returns bytes, so a read that comes up short
and then fails still counts the bytes it got. Compare I/O by ``read_bytes`` on
files larger than the 64 KiB tail read described below.

Types Nimble does not support, such as ``DECIMAL(38)``, ``VECTOR`` and Arrow
dictionary arrays, have no cases, and reads go through one reader rather than
the parallel prefetch reader. For table-level writes and reads, pass
``--paimon_option=file.format:nimble`` to ``paimon-read-write-benchmark`` in a
build with ``-DPAIMON_ENABLE_NIMBLE=ON``.

Nimble has no page index, so a stripe the chunk statistics cannot rule out is
read whole; a projected struct field reads only the streams of the sub-fields
named, with the nulls streams of the structs above them.

``peak_arrow_memory_bytes`` is the peak of the reader's Arrow memory pool only.
For Nimble that pool holds the output arrays, while stream buffers,
decompression scratch and the file tail are allocated outside it; Parquet's pool
also holds pre-buffered column chunks and decoder buffers. The counter therefore
measures different things for the two formats and must not be read as a
comparison of their memory use, nor as process memory.

Stripe pruning at 1% selectivity - ``rows_read`` moves in whole stripes::

   paimon-nimble-format-benchmark \
       --benchmark_filter='BM_NimbleRead_Filtered/keep_pct:1/'

The reader reads the last 64 KiB of a file, and the metadata sections that end
it, when it opens it, so ``read_bytes`` of a pruned read is that tail plus the
projected streams of the stripes kept. ``BM_NimbleRead_LargeFileFiltered``
reads a file ten times larger than the other cases - compare ``read_bytes`` of
``keep_pct:1`` with ``keep_pct:100``::

   paimon-nimble-format-benchmark \
       --benchmark_filter=BM_NimbleRead_LargeFileFiltered

A small file, read once through the tail the reader reads when it opens it -
``read_bytes`` equals ``file_bytes``::

   paimon-nimble-format-benchmark --benchmark_filter=BM_NimbleRead_SmallFile

Sparse selection bitmaps. A bitmap saves work in two ways: a stripe holding no
selected row is skipped whole, saving its I/O as well as its decoding, which
``read_bytes`` and ``stripes_after_filter`` show; and in a stripe that is read,
boolean, fixed-width and string columns decode only the selected rows, reading
Trivial, Constant, FixedBitWidth, Dictionary and Nullable data at those rows
alone, which saves decoding even though the stripe's streams are read whole and
``stripe_rows_read`` still counts all its rows::

   paimon-nimble-format-benchmark --benchmark_filter=BM_NimbleRead_SkipHeavy

The ``SkipHeavy`` cases of the two formats do not return the same rows: at
``stride:8`` Nimble returns the 12,500 selected rows, while Parquet returns
99,972, as neighbouring selected rows merge into ranges it returns whole. Their
times measure different work, so each shows only its own format's pruning. For a
like-for-like comparison, ``BM_NimbleRead_GroupSelection`` and
``BM_ParquetRead_GroupSelection`` read the same flat data, with 25,000-row
stripes and row groups, under a selection bitmap of whole groups (``groups:1``,
``2`` or ``4`` of the file's four), so both read the same groups and return the
same rows::

   paimon-nimble-format-benchmark --benchmark_filter=BM_NimbleRead_GroupSelection
   paimon-parquet-format-benchmark --benchmark_filter=BM_ParquetRead_GroupSelection

Sequential small-file reads
===========================

``paimon-sequential-reader-benchmark`` compares eager construction (``lazy:0``)
with the bounded raw-reader window (``lazy:1``). It requires ORC and
``PAIMON_BUILD_BENCHMARKS=ON``. Each case copies the small checked-in ORC fixture
to 128 or 1024 distinct temporary files, outside the measured interval.
``first_only:1`` closes after the first batch; ``first_only:0`` consumes every
file. Both paths use the same row-kind wrapper and disable batch prefetch to
isolate reader construction.

The measured interval includes reader construction, consumption and close.
Counters report first-batch latency, first-batch and total file opens, initial
footer/setup read calls, peak retained streams, peak Paimon pool allocation,
and bytes read. Pool allocation excludes memory allocated outside Paimon's
pool and is not process RSS. ``items_per_second`` reports returned rows per
second. An optional 1000-microsecond delay per open simulates remote setup
latency; it does not model remote bandwidth or cache behavior.

Run a repeated comparison and save the counters::

   cmake --build build --target paimon-sequential-reader-benchmark
   ./build/debug/paimon-sequential-reader-benchmark \
       --benchmark_filter='BM_SequentialReaders/files:1024/' \
       --benchmark_repetitions=5 \
       --benchmark_out=sequential-readers.json \
       --benchmark_out_format=json
