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

Global Index
============

Global Index is a powerful indexing mechanism for append-only tables.
It enables efficient row-level lookups and filtering without full-table scans.
Paimon C++ supports the following global index types:

- **Bitmap Index**: An index that maps each distinct scalar value to its matching row IDs. The
  file format is compatible with the Java bitmap global index.
- **BTree Index**: An efficient index based on multi-level SST files for scalar column lookups.
- **Range Bitmap Index**: A range bitmap index optimized for range predicates on ordered scalar columns. Extends the bitmap approach by encoding value ordering, enabling efficient less-than, greater-than, and range conditions.
- **Lucene Index**: A full-text search index powered by Lucene++. Supports tokenized text search with the JSON queries of the full-text index: match, multi-match, phrase and boolean queries.
- **Full-Text Index (experimental)**: A full-text search index powered by the native
  ``paimon-full-text-index`` engine. It uses the same index file format as Java Paimon's
  ``full-text`` index.
- **Vector Index (Lumina)**: An approximate nearest neighbor (ANN) index powered by Lumina for vector similarity search with configurable distance metrics.

Global indexes work on top of Data Evolution tables. To use global indexes, your table must have:

- ``'bucket' = '-1'`` (unaware-bucket mode)
- ``'row-tracking.enabled' = 'true'``
- ``'data-evolution.enabled' = 'true'``

Cleaning Up Build Checkpoints
-----------------------------

Checkpoint-enabled index builds remove their checkpoints after a successful build. If a process
crashes, use ``GlobalIndexWriteTask::DeleteCheckpoint`` to remove all checkpoints left by that
task once it is no longer running or being retried:

.. code-block:: cpp

   PAIMON_RETURN_NOT_OK(paimon::GlobalIndexWriteTask::DeleteCheckpoint(
       table_path, "build-task-1", options, file_system));

Checkpoints are stored in ``<table_path>/index/checkpoint/<task_id>`` by default. When
``global-index.external-path`` is configured, they are stored in
``<global-index.external-path>/checkpoint/<task_id>`` instead.

Pass the same table path, task id, and ``global-index.external-path`` configuration used in
``WriteIndex``. Cleanup reads the configuration from the table schema and applies any supplied
options as overrides. Task ids must be unique among builds sharing the same global index directory,
including builds for different tables sharing an external path. The cleanup recursively removes
the whole task directory, other tasks' directories and completed index files are preserved.

Bitmap Index
------------

Bitmap maps each distinct scalar value to a compressed row-ID bitmap. Input keys must be written
in ascending order. Point predicates use direct dictionary lookup, while range and non-prefix
string predicates can scan selected dictionary files within a configurable fallback budget.

**Special Configuration:**

- ``bitmap-index.dictionary-block-size``: Target dictionary block size. Default: ``16KB``.
- ``bitmap-index.compression``: Dictionary block compression codec. Default: ``none``.
- ``bitmap-index.compression-level``: Dictionary block compression level. Default: ``1``.
- ``bitmap-index.fallback-scan-max-size``: Maximum total selected index file size for fallback
  scans. Default: ``256MB``; set to ``0`` to disable fallback scans.

BTree Index
-----------

BTree is an efficient index based on multi-level SST files, supporting rich predicate pushdown, block cache, file-level min/max key pruning, lazy loading, and block compression.

**Special Configuration:**

- **Option**: ``btree-index.bloom-filter.enabled``

  - **Default**: ``false``
  - **Description**: Enables a Bloom filter for BTree point lookups such as equality and ``IN``
    predicates. This can avoid reading data blocks for missing keys.

- **Option**: ``btree-index.read-buffer-size``

  - **Description**: Optional. Specifies the read buffer size for the B-tree index. This setting can be tuned based on query patterns:

    - For **range queries** (e.g., ``VisitLessThan``, ``VisitGreaterOrEqual``), increasing the buffer size (e.g., to 1MB) may improve I/O bandwidth and sequential read performance.
    - For **point queries** (e.g., ``VisitEqual``), buffering can introduce negative effects due to read amplification; it is recommended to leave this option unset.

- **Option**: ``btree-index.fallback-scan-max-size``

  - **Default**: ``256MB``
  - **Description**: Limits the total selected BTree index file size for predicates that require
    an index scan, such as range predicates and non-prefix string predicates. Set it to ``0`` to
    disable fallback scans. Point lookups and prefix lookups are not affected.

Range Bitmap Index
------------------

A range bitmap index optimized for range predicates on ordered scalar columns. It extends the
bitmap approach by encoding value ordering information, enabling efficient evaluation of
less-than, greater-than, and range conditions without scanning all bitmaps.


Lucene Index
------------

A full-text search index powered by Lucene++. It uses ``FullTextSearch`` and the JSON DSL
described in `Full-Text Index (Experimental)`_, translating queries into Lucene queries on the
indexed field:

- ``match``: one term query per analyzed term, combined with OR, or with AND for
  ``"operator": "And"``. ``boost`` sets the boost of the query.
- ``multi_match``: one ``match`` query per column, combined with OR. Every column must be the
  indexed field.
- ``match_phrase`` (alias ``phrase``): a phrase query with an optional ``slop``.
- ``boolean``: a boolean query of the translated ``must``, ``should``, ``must_not`` and
  ``queries`` clauses.

``boost`` queries and fuzzy matching (a ``fuzziness`` other than 0) are rejected with a
``NotImplemented`` status, and a ``column`` other than the indexed field is rejected. The query
text is analyzed with the Jieba tokenizer of the index. Each index shard returns at most ``limit``
rows with the highest Lucene relevance scores.

Duplicate known fields, raw NUL bytes in the JSON text and boosts that do not round to a finite
positive float are rejected, while unknown fields are ignored. As in the native DSL, a query may
nest at most 127 JSON arrays and objects, not counting unknown fields. Leading and trailing Unicode
whitespace in operators, boolean occurrences and column names is trimmed as in the native DSL, and
a column name containing only such whitespace selects the indexed field.

**Special Configuration:**

- **Option**: ``lucene-fts.write.tmp.directory``

  - **Description**: Required when building a persistent Lucene index. Full-text searches build their temporary indexes in memory.

- **Environment Variable**: ``PAIMON_JIEBA_DICT_DIR``

  - **Description**: Specifies the directory containing Jieba dictionary files for Chinese text tokenization. At runtime, the system first checks this environment variable; if not set, it falls back to the compile-time ``JIEBA_TEST_DICT_DIR`` macro (only available in test builds). If neither is available, will fail with an error. A relative directory is resolved against the current working directory. Each dictionary directory is loaded once per process and shared by all Lucene index readers and writers, so changes to its dictionary files take effect only after the process restarts.

Full-Text Index (Experimental)
------------------------------

A full-text search index powered by the native
`paimon-full-text-index <https://github.com/apache/paimon-full-text>`_ engine (0.1.0, built on
Tantivy 0.26). It uses the same index type ``full-text``, option prefix and index file format as
Java Paimon, so index files written by either side are meant to be readable by the other when both
use the same engine version: a reader rejects index files written with another Tantivy version.
Cross-reading is currently verified with index files written by the engine's Python binding
(``paimon-ftindex``), which wraps the same engine as Java Paimon, but not yet with index files
written by Java Paimon itself. Enable it at build time with ``-DPAIMON_ENABLE_FULL_TEXT=ON``; see
:doc:`../building`.

The indexed field must be a ``STRING``, ``CHAR`` or ``VARCHAR`` column. Null values are not
indexed. Unlike in Java Paimon, values that contain NUL characters are rejected, because the native
C API takes NUL-terminated strings; index option keys and values and queries must not contain NUL
characters either. A writer that receives no rows writes no index file.

This index replaces the former experimental ``tantivy-fulltext`` index, whose files cannot be read
by it. Rebuild such indexes with the ``full-text`` index type.

**Queries:**

``FullTextSearch`` is aligned with Java Paimon: it takes the field name, a JSON query, a positive
``limit`` and optional ``include_row_ids``. ``FullTextSearch::query`` is passed to the engine
unchanged and must be a JSON query, for example:

- ``{"match": {"query": "paimon lake"}}``: rows that contain any of the analyzed terms. Add
  ``"operator": "And"`` to require all terms. ``boost``, ``fuzziness``, ``max_expansions`` and
  ``prefix_length`` are optional.
- ``{"multi_match": {"query": "paimon lake", "columns": ["text"]}}``: a ``match`` query on the
  default native index field, with optional per-column ``boosts``.
- ``{"match_phrase": {"query": "data lake"}}``: rows that contain the terms as a phrase. An
  optional ``"slop"`` allows other terms between them.
- ``{"boolean": {"must": [...], "should": [...], "must_not": [...]}}``: combines other queries.
- ``{"boost": {"positive": {...}, "negative": {...}, "negative_boost": 0.5}}``: lowers the score
  of rows that also match the negative query.

The C++ writer indexes one table column. ``FullTextSearch::field_name`` selects that table column,
while ``column`` and ``columns`` in the JSON query name fields inside the native index. The native
field defaults to ``text`` and can be renamed with ``full-text.text-field``. These names do not
enable searches across multiple table columns. For ``lucene-fts``, DSL column names must instead
match the indexed table column.

The query text is analyzed with the analyzer stored in the index file, and an invalid query is
reported as an error status. A search always returns a ``ScoredGlobalIndexResult``. Within each
index shard, the engine ranks matching rows by BM25 score and returns at most ``limit`` rows with
the highest scores. ``include_row_ids`` holds global row ids and restricts the rows that are
ranked; an empty set matches no rows.

Build ``full-text`` and ``lucene-fts`` shards over disjoint global row ID ranges for each
partition, index type and set of indexed fields. A commit rejects a new shard whose range
overlaps a retained shard of the same index. When replacing a shard, remove the old shard
in the same commit.

For both index types, a search across multiple index shards keeps the
``limit`` highest-scoring rows returned by the shards, breaking ties by ascending row id. Which rows
tied at a shard's cutoff score the shard returns is up to its engine.
A shard ignores the ``include_row_ids`` outside the rows it ranks and is not searched if none
remain. The result iterates rows by ascending row id, not by score.

When ``deletion-vectors.enabled`` and ``row-tracking.enabled`` are set, readers created by
``GlobalIndexScan`` rank only the rows that are live in the snapshot the scan reads, as Java Paimon
does, so rows deleted by deletion vectors do not take ``limit`` slots. BM25 statistics still come
from the whole index. A later snapshot can delete some of the matched rows, so pass one snapshot id
to both the index scan and the data scan:

.. code-block:: cpp

   PAIMON_ASSIGN_OR_RAISE(
       std::unique_ptr<paimon::GlobalIndexScan> index_scan,
       paimon::GlobalIndexScan::Create(table_path, snapshot_id, /*partitions=*/std::nullopt,
                                       /*options=*/{}, /*file_system=*/nullptr,
                                       /*executor=*/nullptr, pool));
   PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<paimon::GlobalIndexReader> reader,
                          index_scan->CreateReader("f0", "full-text",
                                                   /*row_range_index=*/std::nullopt));
   PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<paimon::ScoredGlobalIndexResult> result,
                          reader->VisitFullTextSearch(std::make_shared<paimon::FullTextSearch>(
                              "f0", R"({"match":{"query":"paimon lake"}})", /*limit=*/10)));

   paimon::ScanContextBuilder scan_builder(table_path);
   scan_builder.AddOption(paimon::Options::SCAN_MODE, "from-snapshot")
       .AddOption(paimon::Options::SCAN_SNAPSHOT_ID, std::to_string(snapshot_id))
       .SetGlobalIndexResult(result);

**Configuration:**

Table options with the ``full-text.`` prefix are passed to the engine with the prefix removed.
They are only used when writing an index: the analyzer configuration is stored in every index file
and readers use that copy.

.. list-table::
   :header-rows: 1
   :widths: 30 10 60

   * - Option
     - Default
     - Description
   * - ``full-text.tokenizer``
     - ``default``
     - Tokenizer: ``default`` or ``simple`` (split on non-alphanumeric characters),
       ``whitespace``, ``raw`` (no splitting), ``ngram`` (n-grams of the whole text) or ``jieba``
       (Chinese segmentation with a built-in dictionary).
   * - ``full-text.ngram.min-gram``
     - 3
     - Minimum n-gram length of the ``ngram`` tokenizer.
   * - ``full-text.ngram.max-gram``
     - 3
     - Maximum n-gram length of the ``ngram`` tokenizer.
   * - ``full-text.ngram.prefix-only``
     - false
     - Whether the ``ngram`` tokenizer only emits the n-grams that start at the beginning of the
       text.
   * - ``full-text.jieba.search-mode``
     - true
     - Whether the ``jieba`` tokenizer also emits the shorter words contained in long words.
   * - ``full-text.jieba.ordinal-position``
     - true
     - Whether the ``jieba`` tokenizer assigns consecutive token positions.
   * - ``full-text.lower-case``
     - true
     - Whether tokens are lower-cased.
   * - ``full-text.max-token-length``
     - 40
     - Tokens of this many bytes or more are dropped.
   * - ``full-text.ascii-folding``
     - true
     - Whether non-ASCII characters are folded to their ASCII equivalents.
   * - ``full-text.stem``
     - true
     - Whether tokens are stemmed, so that ``run`` matches ``running``.
   * - ``full-text.language``
     - ``english``
     - Language used for stemming and stop words.
   * - ``full-text.remove-stop-words``
     - true
     - Whether the built-in stop words of ``full-text.language`` and ``full-text.stop-words`` are
       removed.
   * - ``full-text.stop-words``
     - (empty)
     - Additional stop words, separated by ``;``. Requires ``full-text.remove-stop-words=true``.
   * - ``full-text.with-position``
     - true
     - Whether token positions are indexed. Phrase queries require positions.

The prefix-stripped options are also stored as a flat JSON object in the metadata of each index
file, as Java Paimon does.

Table-Level Full-Text Search
----------------------------

``FullTextSearchBuilder`` (``paimon/table/source/full_text_search_builder.h``) searches the global
full-text indexes of one column of a data-evolution table, as Java Paimon's
``FullTextSearchBuilder`` does, so a caller does not create index readers or choose index types and
shard ranges. It searches the index files whose indexer supports full-text search
(``GlobalIndexer::SupportsFullTextSearch()``): ``full-text`` and ``lucene-fts``. By default it
searches only indexed rows. To include rows appended since the last build, see `Search Modes`_.

.. code-block:: cpp

   paimon::FullTextSearchBuilder search_builder(table_path);
   search_builder.SetQuery("content", R"({"match":{"query":"paimon lake"}})").SetLimit(10);
   PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<paimon::ScoredGlobalIndexResult> result,
                          search_builder.ExecuteLocal());

   // Read the rows found, with their scores.
   paimon::ScanContextBuilder scan_builder(table_path);
   scan_builder.SetGlobalIndexResult(result);
   PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::ScanContext> scan_context,
                          scan_builder.Finish());
   PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::TableScan> scan,
                          paimon::TableScan::Create(std::move(scan_context)));
   PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<paimon::Plan> data_plan, scan->CreatePlan());

   paimon::ReadContextBuilder read_builder(table_path);
   read_builder.SetReadFieldNames({"id", "content", "_INDEX_SCORE"});
   PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::ReadContext> read_context,
                          read_builder.Finish());
   PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::TableRead> read,
                          paimon::TableRead::Create(std::move(read_context)));
   PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::BatchReader> reader,
                          read->CreateReader(data_plan->Splits()));

The search keeps the ``limit`` highest-scoring candidates across the stored shards and any
temporary index built for unindexed rows. Read ``_INDEX_SCORE`` to retrieve their scores.
Each index returns up to ``limit`` candidates and decides which rows to return when scores tie
at its cutoff. The merge breaks ties among the returned candidates by ascending row id.

- ``SetPartitionFilter()`` restricts the search to some partitions, as in ``ScanContextBuilder``.
- ``WithFilter()`` restricts the search to the rows matching a predicate; see
  `Row Filters`_ below.
- The search reads the snapshot that the time-travel options select, as Java Paimon does: snapshot
  ``scan.snapshot-id``, the snapshot of tag ``scan.tag-name``, the latest snapshot at or before
  ``scan.timestamp`` or ``scan.timestamp-millis``, or else the latest snapshot. At most one of these
  options may be set, and it must agree with an explicit ``scan.mode``: ``from-snapshot`` needs
  ``scan.snapshot-id`` or ``scan.tag-name``, ``from-snapshot-full`` needs ``scan.snapshot-id``,
  ``from-timestamp`` needs ``scan.timestamp`` or ``scan.timestamp-millis``, and ``latest-full`` and
  ``latest`` take none of them. For an explicit snapshot, tag or timestamp, the search resolves
  text and filter columns in the selected snapshot's schema. BLOB field declarations also
  follow that schema unless explicitly overridden. Each call to ``CreatePlan()`` resolves the
  selected tag or timestamp again. Splits from earlier plans still refer to their original
  snapshot. A current search uses the latest table schema.
- Tables with ``query-auth.enabled=true`` require catalog row filters and column masks. Full-text
  search rejects these tables, including for historical queries.
- A shard whose indexed field is the column or that carries it as an extra field is searched.
  When different eligible indexes cover the same row, the planner assigns it to one index for
  ranking. It prefers an index whose primary indexed field is the search column, then orders
  candidates by index type, fields and shard range.
- With deletion vectors, only the rows live in that snapshot are ranked, as described for
  ``GlobalIndexScan`` above.
- After split filtering, a single eligible index search runs on the calling thread. Multiple
  searches are submitted to the executor given to ``WithExecutor()``, and the caller waits for them.
  Without an explicit executor, ``global-index.thread-num`` controls outer concurrency and defaults
  to the CPU count (or 1 if unavailable).
  Each shard returns at most ``limit`` rows. ``GlobalIndexScan`` follows the same policy.
  Bitmap/BTree readers retain independent default 4-thread pools for multi-file reads, regardless
  of ``global-index.thread-num``.
- Submitting nested tasks to the same executor and waiting for them can cause a deadlock.
  For example, calling a reader's ``Visit*()`` method from a task on the executor supplied to
  ``GlobalIndexScan`` can submit shard searches to that same executor and wait for them. With
  only one worker, the calling task occupies the worker, so the queued shard searches cannot run.
  This also applies to ``FullTextSearchBuilder::WithExecutor()``. Even with one split, planning
  or lower-level reads may submit tasks to the same executor and wait for them.
- If Paimon C++ is built without the backend of a ``full-text`` or ``lucene-fts`` index, the
  search fails instead of skipping the index and leaving its rows out of the result.
- A column with a primary-key full-text index (``global-index.full-text.index-columns``,
  ``global-index.full-text.index-column``, or ``pk-full-text.index.columns``) cannot be searched
  yet.

Search Modes
~~~~~~~~~~~~

``full-text-index.search-mode``, or else ``global-index.search-mode``, selects the rows that a
search covers, as in Java Paimon:

.. list-table::
   :header-rows: 1
   :widths: 15 85

   * - Mode
     - Rows searched
   * - ``fast`` (default)
     - Only the rows that an index shard covers.
   * - ``full``
     - Also the rows below the next row id of the snapshot that no single-field full-text index
       covers. Planning reads no data manifest, and the read skips the rows outside the searched
       partitions.
   * - ``detail``
     - Also the rows of the data files in the searched partitions that no single-field full-text
       index covers. Planning reads the data manifests to find them.

If the selected partitions have no full-text index for the column, the search returns no rows.
Otherwise, ``full`` and ``detail`` add one ``RawFullTextSearchSplit`` for the gaps in coverage when
the snapshot has a positive next row id.
As in Java Paimon, this coverage counts only single-field full-text index definitions. Multi-field
indexes can serve the searched column as their primary or extra field, but do not reduce the raw
ranges. Coverage includes every single-field definition, even if shard selection chooses another
index to rank its rows.
The worker combines the raw ranges and reads the text column, ``_ROW_ID``, and any filter columns
from the planned snapshot. If the ranges contain live, non-null text, the worker builds one
in-memory index with the first selected shard's backend and searches it with the same query and
limit. Both ``full-text`` and ``lucene-fts`` keep the temporary index segments and archive in memory.
A worker can search these rows without a writable local temporary directory.
Set analyzer options such as ``full-text.tokenizer`` in the table or search options to
match the existing index.

The temporary index scores against its own corpus of live, non-null text. Planning excludes raw
ranges from every stored split's search ranges and omits stored splits with no remaining search
rows. It preserves physical shard ranges for row id translation. A row in a raw range therefore
appears only if its current text matches, even when workers read the splits independently.
The final top-k combines hits from the temporary index and the remaining indexed rows.

.. code-block:: cpp

   search_builder.AddOption("full-text-index.search-mode", "full");

Row Filters
~~~~~~~~~~~

``WithFilter()`` adds a row filter, as Java Paimon's ``withFilter`` does. Only the matching rows are
ranked, so the result is the top ``limit`` rows among them, not a filtered subset of the unfiltered
top ``limit``. The matching rows are handed to the existing index as include row ids, so BM25
statistics stay those of the whole index shard. Repeated calls are ANDed. Conjuncts over partition
fields alone restrict the partitions instead, ANDed with ``SetPartitionFilter()``. As in Java
Paimon, any other conjunct still filters rows but also restricts the partitions to those it
implies: ``(p = 1 AND a > 0) OR (p = 2 AND a > 0)`` searches only partitions ``p = 1`` and
``p = 2``.

.. code-block:: cpp

   auto filter = paimon::PredicateBuilder::Equal(/*field_index=*/1, "category",
                                                 paimon::FieldType::INT, paimon::Literal(7));
   search_builder.WithFilter(filter);

On a full-text index shard, ``scalar-index.prefilter.search-mode`` controls how the reader finds
rows that satisfy the filter before ranking. It falls back to an explicit
``scalar-index.search-mode``, then an explicit ``global-index.search-mode``, then ``fast``.

- In ``fast`` mode, only rows identified by a scalar index can qualify. If no index can evaluate
  the filter, the reader skips the shard's rows and logs a warning.
- In ``full`` and ``detail``, the reader checks the filter directly against the data wherever a
  filter column lacks index coverage. If no index can evaluate the filter, the reader checks the
  covered rows against the data as well. See `Search Modes`_ for how each mode finds gaps.
- In any mode, an index may return candidates that still need verification, for example for a
  ``Contains``, ``EndsWith`` or ``Like`` predicate on a BTree index. By default the reader excludes
  those candidates and logs a warning. Set ``global-index.filter.refine-from-data=true`` to check
  them against the planned snapshot. This option does not affect rows read directly to fill gaps.

A raw split always evaluates the filter on its data. All its live, non-null text contributes to
the temporary index's scores, even when the filter excludes a row from the results.

Only single-field scalar indexes evaluate a filter. A filter with a
``PredicateBuilder::FullTextMatch`` predicate fails with ``NotImplemented``.

Pinning the Data Read
~~~~~~~~~~~~~~~~~~~~~

The row ids in a search result belong to the planning snapshot. Use ``NewFullTextScan()`` to get
its ID and set both ``scan.mode`` and ``scan.snapshot-id`` on the data scan. If a tag retains an
expired snapshot, set ``scan.mode`` to ``from-snapshot`` and select the tag with ``scan.tag-name``.
A tag can move between the search and the data scan. Check that both plans have the same
``SnapshotId()`` before reading the rows.

.. code-block:: cpp

   PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::FullTextScan> search_scan,
                          search_builder.NewFullTextScan());
   PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<paimon::FullTextScan::Plan> plan,
                          search_scan->CreatePlan());
   PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::FullTextRead> search_read,
                          search_builder.NewFullTextRead());
   PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<paimon::ScoredGlobalIndexResult> result,
                          search_read->Read(*plan));

   paimon::ScanContextBuilder scan_builder(table_path);
   scan_builder.SetGlobalIndexResult(result);
   if (plan->SnapshotId()) {
       scan_builder.AddOption(paimon::Options::SCAN_MODE, "from-snapshot")
           .AddOption(paimon::Options::SCAN_SNAPSHOT_ID, std::to_string(*plan->SnapshotId()));
   }

``ExecuteLocal()`` plans and searches in one process. To plan in one process and search in others,
plan with ``NewFullTextScan()``, ship the splits with ``FullTextSearchSplit::Serialize()`` and
``FullTextSearchSplit::Deserialize()``, and search them with the ``NewFullTextRead()`` of a builder
for the same table, column, query, limit, partitions, row filter and search options. The serialized
form is versioned and specific to Paimon C++. Each split records its snapshot. A worker configured
with an explicit snapshot ID can use a tag that retains that snapshot after its file expires.
Stored index splits from version 3 and all raw splits carry the planning schema ID. A worker
rejects these splits if the searched column name now refers to a different field ID, even when
both fields belong to the same index. Raw split version 1 records the text field ID explicitly.
Workers use the planning schema for index fields, row filters and BLOB storage declarations.
For example, if an integer filter column is replaced by a BLOB view with the same name, the
worker still reads the original integer column. Explicit BLOB field options take precedence.
When all supplied splits lack a schema ID, workers use their own schema.
Stored splits carry scalar index files only for their assigned search ranges. A worker also
reads deletion vectors only for data files that intersect those ranges.
When several workers search the splits, merge their results and keep the ``limit`` highest-scoring
rows. The planner assigns disjoint search ranges to stored and raw splits before serialization.
If you supply overlapping splits to one read, it excludes the raw ranges from the stored search
before ranking.

.. code-block:: cpp

   // Planning process.
   PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::FullTextScan> scan,
                          search_builder.NewFullTextScan());
   PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<paimon::FullTextScan::Plan> plan, scan->CreatePlan());
   for (const auto& split : plan->Splits()) {
       PAIMON_ASSIGN_OR_RAISE(std::string bytes,
                              paimon::FullTextSearchSplit::Serialize(split, pool));
       // Send `bytes` to a searching process.
   }

   // Searching process.
   std::vector<std::shared_ptr<paimon::FullTextSearchSplit>> splits;
   PAIMON_ASSIGN_OR_RAISE(
       std::shared_ptr<paimon::FullTextSearchSplit> split,
       paimon::FullTextSearchSplit::Deserialize(bytes.data(), bytes.size(), pool));
   splits.push_back(std::move(split));
   PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::FullTextRead> read,
                          search_builder.NewFullTextRead());
   PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<paimon::ScoredGlobalIndexResult> result,
                          read->Read(splits));

Vector Index (Lumina)
---------------------

An approximate nearest neighbor (ANN) index powered by Lumina for vector similarity search.
It supports high-dimensional vector search with configurable distance metrics and encoding strategies.
For more configurations, refer to the ``docs/reference`` directory in the Lumina release package.

When ``deletion-vectors.enabled`` and ``row-tracking.enabled`` are set, readers created by
``GlobalIndexScan`` search only the rows that are live in the snapshot the scan reads, as Java
Paimon does, so rows deleted by deletion vectors do not take ``limit`` slots. The live rows are
combined with the ``pre_filter`` of the ``VectorSearch``. In Data Evolution tables, only the
deletion vectors of the data files the index covers are read. As for full-text search, pass one
snapshot id to both the index scan and the data scan.

A low-level ``GlobalIndexReader`` returns up to ``limit`` rows from each shard. Its merged
result can therefore contain more than ``limit`` rows.

For table-level top-k on a Data Evolution table, use ``VectorSearchBuilder`` from
``paimon/table/source/vector_search_builder.h``. Set the column, query vector and distance metric
with ``SetQuery("embedding", vector, paimon::VectorSearch::DistanceType::EUCLIDEAN)``, then call
``SetLimit(k)`` and ``ExecuteLocal()``. The distance metric must be ``EUCLIDEAN``,
``INNER_PRODUCT`` or ``COSINE`` and match the underlying index metric.
``VectorSearchBuilder`` and the Lumina backend accept ``list<float>`` and
``fixed_size_list<float>`` columns, and validate the query and index dimension against
``fixed_size_list<float>``. Tables with
``query-auth.enabled=true`` are rejected with ``NotImplemented`` because table search does not apply
catalog row filters or column masks. Higher scores indicate more similar vectors. For Lumina, the
table-level score is ``1 / (1 + squared_distance)`` for L2, cosine similarity for cosine, and the dot
product for inner product. Pass the returned row ids and scores to
``ScanContextBuilder::SetGlobalIndexResult()`` to read the matching rows.
To reuse a snapshot and its filters, create a plan with ``VectorScan::CreatePlan()``
and pass it to ``VectorRead::Read()`` in the same process. Each read can use a different
query vector, limit, candidate multiplier and builder-level ``global-index.filter.refine-from-data``
setting.
Creating another plan resolves the snapshot selector again. An existing plan retains the
snapshot metadata and can still be read after the snapshot file expires, provided its index
and data files remain available.
Vector queries across multiple shards use the executor supplied by ``WithExecutor()`` or an
executor sized by ``global-index.thread-num``. A reused plan keeps the executor it was created
with. When the search must verify candidates against table data, it does so after each group of
shard queries completes.
Scalar prefilters consider only live rows in the searched ranges. A scalar index file covering
no such rows cannot decide a filter or force a fallback. Vector search skips shards that cannot
contain matching live rows and avoids reading deletion vectors for unrelated data files.
If a searched shard declines the query, the other shards can still contribute hits.
An error while opening or querying a searched shard fails the search.

Hybrid Search
-------------

``HybridSearchBuilder`` combines vector and full-text routes on a Data Evolution table.
Each route runs against the same snapshot, applies the partition and row filters, and contributes
up to its own limit of candidates. For current (non-time-travel) searches, column names resolve
against the builder's planning schema (the branch's latest schema for path-based builders, or the
loaded ``Table``'s schema advancing when the selected snapshot has a newer schema ID) while
live-row filtering follows the selected snapshot schema's ``deletion-vectors.enabled`` setting
unless explicitly overridden in ``SetOptions()``; overriding
``deletion-vectors.enabled=false`` skips deletion vectors and can rank deleted rows. Stored
``IndexFullTextSearchSplit`` version 4 records both the planning schema ID and the snapshot schema
ID so workers retain the selected snapshot's deletion-vector configuration even after snapshot
expiry. Workers must be upgraded to a version that reads split version 4 before planners emit v4
splits; if a deletion-vector-enabled snapshot expires without a retaining tag (or a legacy v1-v3
split on an evolved table cannot verify snapshot deletion-vector settings), reading fails with
``NotExist`` rather than returning deleted rows unless ``deletion-vectors.enabled=false`` is
explicitly overridden. A route's weight defaults to 1 and must be finite and positive. An empty
route contributes no scores. The final limit controls how many distinct rows survive fusion. Tables
with ``query-auth.enabled=true`` are rejected with ``NotImplemented``. Vector routes accept
``list<float>`` and ``fixed_size_list<float>`` columns, reject centroid-routed vector indexes with
``NotImplemented``, and support only the ``fast`` vector index search mode.
When a row filter is set, a vector route's effective scalar prefilter mode
(``scalar-index.prefilter.search-mode`` -> ``scalar-index.search-mode`` ->
``global-index.search-mode`` -> ``fast``) must also resolve to ``fast``. To run full-text routes
in ``full`` scalar prefilter mode alongside filtered vector routes, set
``scalar-index.prefilter.search-mode=full`` (or ``scalar-index.search-mode=full``) on the builder
and override ``scalar-index.prefilter.search-mode=fast`` in ``AddVectorRoute()``'s options.
Full-text routes use the builder's full-text and scalar prefilter options as described in
`Search Modes`_ and `Row Filters`_.
Set ``PAIMON_ENABLE_LUMINA=ON`` when building with Lumina. Enable the backend that matches
the table's full-text indexes with ``PAIMON_ENABLE_FULL_TEXT=ON`` for ``full-text`` or
``PAIMON_ENABLE_LUCENE=ON`` for ``lucene-fts``.

Each call to ``WithPartitionFilter()`` on a vector or hybrid builder intersects the current
partition selection with the union of the supplied specs. An empty list adds no restriction.
Each call to ``WithFilter()`` adds a conjunct to the search filter. If a conjunct uses
only partition keys, the search intersects it with the selection from ``WithPartitionFilter()``.

Builders created by a ``Table`` inherit its branch and start from that ``Table`` instance's loaded
schema (advancing only if the selected snapshot has a newer schema ID), whereas a path-based
builder loads the branch's latest schema. To search a different branch or pick up schema changes
without a newer snapshot, reload the table or construct the builder from its path and set the
``branch`` option.
Use ``SetOptions()`` to select a snapshot, tag or timestamp, or to set table-wide search options
such as ``global-index.filter.refine-from-data``. The options passed to ``AddVectorRoute()`` or
``VectorSearchBuilder::SetQuery()`` tune the backend and can override the vector and scalar
prefilter search modes and the candidate multiplier for that query.

In ``fast`` mode, if scalar indexes can evaluate a vector route's filter, only rows
identified by those indexes are eligible. Filter exactness is evaluated only over rows eligible
for ranking in the current route (live rows within the route's searched ranges and surviving
``AND`` intersections), so bitmap ``Contains``/``EndsWith``/``Like`` matches remain exact even
when BTree shards only produce deleted, out-of-range, or intersected-out candidates, and rows
proved by a fully evaluated ``OR`` branch remain exact once enclosing ``AND`` predicates eliminate
rows from partially evaluated sibling branches. Mixed live bitmap and BTree candidates (or
surviving rows from an unevaluated conjunct) still require verification. By default, the search
logs
a warning and excludes scalar index candidates that require verification. An excluded row receives
no contribution from that route. Its fused score may decrease, or the row may disappear from the
result if no other route returns it. Set ``global-index.filter.refine-from-data=true`` to check
them against table data.
When no scalar index can evaluate the filter, a vector route fetches up to
``limit × vector-index.post-filter.candidates-factor`` candidates from each shard and
checks them against the pinned data. The factor defaults to 10 and can be set per vector
route. A selective predicate may leave fewer than ``limit`` matches. Full-text routes
apply the rules in `Row Filters`_.

To read the matching rows while the table is changing, choose a snapshot before searching.
Set ``scan.mode=from-snapshot`` and the same ``scan.snapshot-id`` on both the search and
the data scan. A ``scan.tag-name`` also works if the tag points to the same snapshot for
both operations. The search resolves columns using the selected snapshot's field IDs.
Pass the fused result to ``ScanContextBuilder::SetGlobalIndexResult()`` to read those rows
and their ``_INDEX_SCORE``.

Time-travel selector support differs by API:

.. list-table::
   :header-rows: 1
   :widths: 44 14 14 14 14

   * - API
     - Latest
     - Snapshot ID
     - Tag
     - Timestamp
   * - ``VectorSearchBuilder`` / ``HybridSearchBuilder`` / ``FullTextSearchBuilder``
     - Supported
     - Supported
     - Supported
     - Supported
   * - ``GlobalIndexScan::Create()``
     - Supported
     - Supported
     - N/A
     - N/A
   * - ``DataEvolutionBatchScan`` automatic global index evaluation
     - Supported
     - Supported
     - Unsupported
     - Unsupported

Java time-travel selectors ``scan.version`` and ``scan.watermark`` are not supported for search
and return ``NotImplemented`` rather than silently reading the latest snapshot.

Scalar global indexes written on Data Evolution tables record their source schema ID so searches
automatically skip scalar index files whose indexed column type has evolved (for example,
widening ``INT`` to ``BIGINT``) or whose historical schema is no longer available. When automatic
global index evaluation in ``DataEvolutionBatchScan`` skips a schema-incompatible scalar index on a
predicate field, it conservatively falls back to an ordinary data scan so rows in partially
incompatible ranges are not missed. Legacy scalar index files created without source schema
metadata cannot detect column type widening and should be rebuilt after widening an indexed column.
Primary vector and full-text index files are not filtered by scalar source-schema checks.

.. code-block:: cpp

   #include "paimon/catalog/table.h"
   #include "paimon/defs.h"
   #include "paimon/read_context.h"
   #include "paimon/reader/batch_reader.h"
   #include "paimon/scan_context.h"
   #include "paimon/table/source/hybrid_search_builder.h"
   #include "paimon/table/source/table_read.h"
   #include "paimon/table/source/table_scan.h"

   const std::map<std::string, std::string> options = {
       {paimon::Options::SCAN_MODE, "from-snapshot"},
       {paimon::Options::SCAN_SNAPSHOT_ID, std::to_string(snapshot_id)},
   };
   PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::HybridSearchBuilder> search,
                          table->NewHybridSearchBuilder());
   search->SetOptions(options)
       .AddVectorRoute("embedding", {0.1f, 0.9f}, paimon::VectorSearch::DistanceType::EUCLIDEAN, 20)
       .AddFullTextRoute("content", R"({"match":{"query":"paimon lake"}})", 30, 2.0f)
       .WithRanker(paimon::HybridSearchRanker::Type::WEIGHTED_SCORE)
       .SetLimit(10);
   PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<paimon::ScoredGlobalIndexResult> hits,
                          search->ExecuteLocal());
   paimon::ScanContextBuilder scan_builder(table->GetRootPath());
   scan_builder.SetOptions(options).SetGlobalIndexResult(hits);
   PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::ScanContext> context, scan_builder.Finish());
   PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::TableScan> scan,
                          table->NewScan(std::move(context)));
   PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<paimon::Plan> plan, scan->CreatePlan());

   paimon::ReadContextBuilder read_builder(table->GetRootPath());
   read_builder.SetReadFieldNames({"content", "_INDEX_SCORE"});
   PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::ReadContext> read_context, read_builder.Finish());
   PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::TableRead> read,
                          table->NewRead(std::move(read_context)));
   PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<paimon::BatchReader> reader,
                          read->CreateReader(plan->Splits()));

Select the fusion strategy with ``WithRanker()`` using ``HybridSearchRanker::Type`` (or parse a
ranker name with ``HybridSearchRanker::Parse()``). The default ranker, ``RRF`` (``"rrf"``), sums
``weight / (60 + rank)``. ``MRR`` (``"mrr"``) sums ``weight / rank``. Both count ranks from one
and order tied route scores by ascending row id. For a route with finite scores,
``WEIGHTED_SCORE`` (``"weighted_score"``) rescales them to [0, 1] and multiplies them by the route
weight. If all scores are equal or any score is NaN, every hit receives the route weight. The
ranker sums these contributions by row id. Final ties favor the smaller row id. The result iterates
in ascending row-id order.

Source-backed primary-key indexes use file-local physical positions and currently return
``NotImplemented`` for table-level hybrid search. Format tables also return ``NotImplemented``
when accessed through the catalog or a path containing their schema.
