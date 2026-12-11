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

.. Ported from the Paimon documentation:
.. https://github.com/apache/paimon/blob/master/docs/content/append-table/overview.md

Append Only Table
=================
If a table does not have a primary key defined, it is an append table.
Ordinary append writes accept ``INSERT`` rows only and do not apply upserts
or deletes by key.

Fixed-bucket append tables preserve append order by default
(``bucket-append-ordered = true``). Set it to ``false`` to allow unordered writes
and custom compaction of files that are not contiguous in append order.
In unordered mode, ``write-only = true`` skips restoring historical files and
sequence numbers; with ``write-only = false``, historical files are restored for
compaction even if the write context requests ignoring previous files.

The experimental real-time append deduplicate mode is an exception. With
``realtime.deduplicate-key-fields`` configured, it also accepts ``UPDATE_AFTER``,
``DELETE`` and ``UPDATE_BEFORE``, using deletion vectors to hide superseded
rows. The table still has no primary key; deduplication is scoped to each
partition-bucket. See :doc:`realtime` for the required schema, options and
shared context.

Write Buffer
------------
By default, an append writer sends each ``RecordBatch`` straight to a data file
writer and reports no memory to the write memory manager. Writing to many
partitions or buckets at once can then use a lot of memory, because every
active ``(partition, bucket)`` writer keeps an open data file writer.

.. list-table::
   :header-rows: 1

   * - Option
     - Default
     - Description
   * - ``write-buffer-for-append``
     - ``false``
     - Buffer written batches in memory until the next flush and report their
       size to the write memory manager.
   * - ``write-max-writers-to-spill``
     - ``10``
     - Number of active writers at which creating the next one, the 11th by
       default, switches every writer to a spillable write buffer.
   * - ``write-buffer-spillable``
     - ``true``
     - Whether a buffer enabled by ``write-buffer-for-append`` may spill.
   * - ``write-buffer-size``
     - ``256 mb``
     - Estimated in-memory threshold shared by the write buffers of one
       ``FileStoreWrite``. Once reached, the largest buffer spills or flushes.
       Each buffered batch counts the Arrow buffers it references up to its
       last row, so columns sliced from larger columns keep more memory alive
       than they count; copy them before writing. Memory held by data file
       writers is not counted.
   * - ``write-buffer-spill.max-disk-size``
     - unlimited
     - Disk budget for the spill files of one writer, checked before each spill,
       so a single spill can go past it.

Spill files are temporary Arrow IPC files under the directory set with
``WriteContextBuilder::WithTempDirectory()``, written and read with the
threads set by ``WriteContextBuilder::SetWriteBufferSpillThreadNumber()``.
Without a temporary directory, a buffer never spills: under memory pressure it
writes data files instead. The spill directory is created under it when the
first writer that may spill is created, or when the writers switch. If that
fails, e.g. because the path is a regular file, the write logs the path and the
reason as a warning once, its buffers write data files instead of spilling and
its writers never switch; no rows are lost and no spill file is left. Failing to
write or close a spill file is an error instead, as described below.

When ``write-buffer-for-append = true``, each writer buffers its batches. Under
memory pressure, a spillable buffer moves them to a spill file; otherwise the
writer flushes them to data files. ``PrepareCommit()`` replays the spill files
and the in-memory batches, in write order, into data files and then deletes the
spill files.

Independently of ``write-buffer-for-append``, once a write has
``write-max-writers-to-spill`` active writers, creating the next one first
switches every active writer, and every writer created afterwards, to a
spillable write buffer. The switch requires a temporary directory whose spill
directory can be created, and overrides ``write-buffer-spillable = false``. A
writer that already has a buffer keeps its rows and starts spilling. As in
Paimon Java, a writer without one closes the data files it was writing, reads
their rows back into its new buffer ahead of later rows, so the bucket keeps its
write order, and deletes the files. The rows count toward the shared
``write-buffer-size`` as they are read back, so the largest buffers spill, or
flush data files once their spill files reach
``write-buffer-spill.max-disk-size``, before the switched writers together go
past it. If closing or reading them back fails, the files are deleted anyway and
the writer fails as described below.

The disk budget is checked by each writer before it spills: once the spill
files of a writer reach ``write-buffer-spill.max-disk-size``, the writer
flushes its buffered rows to data files instead, which releases the spill
files. A spill file that fails to be deleted keeps counting toward the budget
and is deleted again on the next flush or close.

The write buffer does not apply to:

- writes whose schema has BLOB fields written to dedicated ``.blob`` files,
  including a write of selected columns that contains such a field. BLOB
  fields stored inline through ``blob-descriptor-field`` or
  ``blob-view-field`` are buffered and can switch.
- real-time writes. See :doc:`realtime` for how real-time stores spill.

Closing a writer deletes its spill files and the data files it flushed that
were never returned by ``PrepareCommit()``, even when syncing its compaction
fails.

After an I/O error from ``Write()`` or ``PrepareCommit()``, close the
``FileStoreWrite`` and write the rows since the last commit again with a new
one. Within one writer:

- a failed replay discards its partial data files and keeps the buffered rows,
  so the next flush of that writer does not duplicate them.
- once a writer accepted rows it can no longer commit exactly once, e.g. when
  closing or reading back its data files fails during a switch, or a spill or
  flush fails after a batch was accepted, every later ``Write()`` or
  ``PrepareCommit()`` that reaches it returns the error, instead of committing
  without those rows or with them twice.
