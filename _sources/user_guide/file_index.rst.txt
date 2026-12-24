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

File Index
==========

Attach indexes before committing data files
------------------------------------------

``AppendFileIndexWrite::AttachIndexes`` supports managed append tables with fixed buckets.
It takes pending commit messages, merges serialized payloads into one external index
file per requested data file, and returns updated messages. No snapshot is required.
Set ``file-index.write.enabled=false`` to skip building configured file indexes
while writing or compacting data files. The default is ``true``. ``AttachIndexes``
requires the effective value to be ``true`` after applying caller overrides. Real-time
deduplication requires ``file-index.write.enabled=true`` and an exact index
on ``_REALTIME_OFFSET``.

Inputs use the original field names and physical row positions, including DV-deleted
rows. This example assumes one pending message adding one file and a serialized
bitmap stream ``payload`` for that file. Pass the bucket directory for that message
as ``bucket_path``, for example ``/warehouse/t/part=10/bucket-0``.

.. code-block:: cpp

   #include "paimon/append/append_file_index_write.h"

   PAIMON_ASSIGN_OR_RAISE(
       std::vector<paimon::SimpleDataFileMeta> files,
       messages.front()->GetAddedDataFiles(bucket_path));
   std::vector<paimon::DataFileIndexInput> inputs = {
       {files.front().file_name, {{"original_field_name", "bitmap", payload}}}};
   PAIMON_ASSIGN_OR_RAISE(
       std::vector<std::shared_ptr<paimon::CommitMessage>> indexed_messages,
       paimon::AppendFileIndexWrite::AttachIndexes(
           table_path, branch, options, messages, inputs,
           file_system, pool));

Pass messages from ``FileStoreWrite::PrepareCommit`` for the same table and branch.
Requested files must be in ``NewFiles`` or ``CompactAfter``. Message order and other
increments are preserved; input messages are not modified. Null file system or pool
selects internal defaults. Input streams are borrowed synchronously and are not closed.

Existing targets are reused without reading or writing index payloads, and commit
messages are still prepared. Otherwise, index files are published from UUID temporary
files using ``Rename``. If the target appears meanwhile, it is reused and the temporary
file is cleaned up best-effort. Existing contents are not validated.
Concurrent publication requires atomic rename without overwrite from the file system.

Commit ``indexed_messages`` with ``FileStoreCommit`` instead of the original messages.

Full-text predicates and root TopK
----------------------------------

Enable ``ReadContextBuilder::EnablePreciseFileIndexEvaluate(true)`` to precisely
filter rows at the file-index-query stage, before reading all columns requested by
the query from each data file. It evaluates the complete predicate to compute
exact matching row positions within that file.

``FileIndexResult::IsExact()`` reports whether a result needs scalar rechecking
within the candidates used for that evaluation. ``Remain`` is not exact, while
``Skip`` is exact. A bitmap alone does not imply exactness. Combining different
predicates preserves an exact guarantee only when justified by both results.
Scalar index results never omit matches, but inexact results may contain false
positives.

For nanosecond timestamp columns, Bitmap and BSI indexes only prune ``IS NULL``
and ``IS NOT NULL`` predicates. Value predicates retain all candidates and require
data filtering, even when the query literal is microsecond-aligned, because stored
index values lose nanosecond precision. This also applies to existing indexes.
RangeBitmap rejects nanosecond timestamp columns when creating an index writer;
it supports timestamp precision up to microseconds.

For a root full-text or vector TopK request, predicate filtering, row-range
restrictions and deletion vectors are applied before the TopK limit. Filtering after
TopK truncation could discard selected rows. The final row positions are then passed
to the data-file reader to restrict the read of all requested columns.

The option defaults to ``false`` and requires ``file-index.read.enabled=true``.
Full-text predicates and root TopK requests require this option; configuring
them while it is disabled is rejected by ``ReadContextBuilder::Finish()``.

``PredicateBuilder::FullTextMatch`` creates a ``LeafPredicate`` for a full-text
condition without TopK truncation. Pass the indexed column's type as the second
argument, either ``FieldType::STRING`` or ``FieldType::BINARY``. Both types use
the same JSON DSL query string as ``FullTextSearch``. The predicate holds a shared
``FullTextMatch`` request. Do not modify it after passing it to a predicate or read context.

Pass the same complete predicate to ``ScanContextBuilder::SetPredicate`` and
``ReadContextBuilder::SetPredicate``. Only the reader evaluates ``FullTextMatch``.
For ``match AND price < 10``, the scan can use statistics and embedded file indexes
on ``price`` to prune files. For ``match OR price < 10``, the scan leaves the whole
expression to the reader.

Compose full-text and scalar predicates with the existing
``PredicateBuilder::And`` and ``PredicateBuilder::Or`` factories. Referenced fields
need not appear in the output projection. Table reads resolve predicate fields by
name and rebind their execution indices; supplied ``field_index`` values are not
validated. For a table containing ``body`` and ``price``, the following constructs
``body matches "apple" OR price < 10``:

.. code-block:: cpp

   auto request = std::make_shared<paimon::FullTextMatch>(
       "body", R"({"match":{"query":"apple"}})");
   PAIMON_ASSIGN_OR_RAISE(
       std::shared_ptr<paimon::Predicate> text,
       paimon::PredicateBuilder::FullTextMatch(0, paimon::FieldType::STRING, request));
   auto price = paimon::PredicateBuilder::LessThan(
       1, "price", paimon::FieldType::INT, paimon::Literal(10));
   PAIMON_ASSIGN_OR_RAISE(
       std::shared_ptr<paimon::Predicate> filter,
       paimon::PredicateBuilder::Or({text, price}));
   paimon::ScanContextBuilder scan_builder(table_path);
   scan_builder.SetPredicate(filter);
   paimon::ReadContextBuilder builder(table_path);
   builder.EnablePreciseFileIndexEvaluate(true)
       .SetReadFieldNames({"body", "price"})
       .SetPredicate(filter);

``SetVectorSearch`` and ``SetFullTextSearch`` configure a separate root TopK
request. They are mutually exclusive and require a positive limit. The intended
semantics are to filter by the complete predicate before ranking; the TopK search
field does not need to be projected. A full-text match inside a predicate never
has a TopK limit.

Score output is requested through an explicit ``_<field>_INDEX_SCORE``
projection. Precise evaluation rejects the unnamed ``_INDEX_SCORE`` column,
whether selected by field name, field ID or an explicit read schema.
For example, request the score of a full-text
predicate by projecting ``_body_INDEX_SCORE``:

.. code-block:: cpp

   auto request = std::make_shared<paimon::FullTextMatch>(
       "body", R"({"match":{"query":"apple"}})");
   PAIMON_ASSIGN_OR_RAISE(
       std::shared_ptr<paimon::Predicate> text,
       paimon::PredicateBuilder::FullTextMatch(0, paimon::FieldType::STRING, request));
   paimon::ReadContextBuilder builder(table_path);
   builder.EnablePreciseFileIndexEvaluate(true)
       .SetReadFieldNames({"body", "_body_INDEX_SCORE"})
       .SetPredicate(text);

Score fields have type ``float32`` and preserve the source field's exact name,
including case. Select them with ``SetReadFieldNames`` or ``SetReadSchema``;
they have no persistent field IDs for ``SetReadFieldIds``. Reading all table
fields does not implicitly add score fields.

Each projected score must have exactly one search condition as its source.
The source may be a root TopK request or a full-text predicate. A full-text
predicate whose score is projected cannot have an OR ancestor, and its field
cannot occur in another search condition, including the root TopK request.
An ordinary scalar predicate on the same field is allowed. For example, when
projecting the score of ``match``, ``match AND (p OR q)`` is valid, while
``match OR p`` is rejected. Without that score projection, both OR branches and
repeated full-text search fields are allowed. These checks use the effective
read projection, after resolving the read schema.

Windowed precise reads and per-file limits
-----------------------------------------

Configure ``precise-file-index.limit-per-file`` and ``precise-file-index.window-size``
to evaluate index predicates in physical-row windows and stop when the configured
number of exact matching rows has been collected from a data file. These C++-only
settings apply to file reads with ``EnablePreciseFileIndexEvaluate(true)``.
Precise real-time reads reject both settings.

.. code-block:: cpp

   ReadContextBuilder builder(table_path);
   builder.EnablePreciseFileIndexEvaluate(true)
       .AddOption("precise-file-index.limit-per-file", "100")
       .AddOption("precise-file-index.window-size", "4096");

With neither setting, predicate evaluation completes without a per-file row limit.
When only a limit is configured, the window size defaults to that limit. Configuring
a window without a limit returns an error. An explicitly configured window must be
positive. A zero limit returns no rows before evaluating any windows.

Reducing index I/O requires native window support. If no reader supports a leaf
predicate in a window, Paimon discards the partial results, evaluates the entire
predicate once over the file's eligible rows, and then applies the limit.

The limit applies independently to each data file. A single file can contain all
of the global TopK matches, so limiting it before ranking can discard valid results.
Configuring ``precise-file-index.limit-per-file`` with ``VectorSearch`` or
``FullTextSearch`` returns an error regardless of the limit or K.
The ``FullTextMatch`` predicate still supports windowed reads with a per-file limit.
