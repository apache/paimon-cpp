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
Scan
===========

.. _cpp-api-scan:

Bucket pruning
==============

For fixed-bucket append and primary-key tables, an equality predicate on every bucket key lets
the scan derive the target bucket using the table's bucket function. Other buckets
are excluded from the scan plan without requiring an explicit bucket ID from the
caller. An explicit bucket filter takes precedence. Queries that do not constrain
all bucket keys with equality, and bucket-unaware tables, keep the existing scan
behavior. Both scan types use a shared selector that computes the bucket with
each manifest entry's total bucket count, so rescaled files are not filtered using
the current table's bucket count. Historical schemas remain eligible when their ordered bucket-key field IDs,
types and bucket function match. Changes to unrelated columns do not disable
pruning. Incompatible bucket schemas and nonpositive total bucket counts retain
the existing filtering behavior.

This inference prunes data files at the manifest-entry level. Manifest min/max-bucket
skipping requires an explicit bucket filter. When the snapshot live-manifest-entry
cache is enabled, inferred scans cache candidates by bucket, current bucket count
and current schema ID. Files with other bucket counts or schema IDs remain in the
cached candidates and are filtered after lookup. This permits cache reuse without
discarding files that require a different bucket calculation or schema fallback.

Decimal literals are rescaled to the bucket field's type only when the conversion
is exact. NaN literals and decimals that cannot be represented exactly disable
inferred bucket pruning.

External batch readers
======================

A list of file paths alone cannot tell a reader whether it needs to merge rows,
apply deletion vectors or convert fields. To request that information, use
``TableScan::CreateForExternalRead`` instead of ``TableScan::Create``. This opts into
extra validation of the live files during planning. The ordinary scan does not
retain this information.

Include ``paimon/api.h``. Pin a main-branch snapshot and obtain its authorized schema
from the same table root and file system. Supply that JSON through ``SetTableSchema()``
on both builders, with identical options and absolute paths. Refresh it after schema or
permission changes. Paimon trusts this input without rereading it. Two equal requests
cannot establish that the supplied schema came from this table.

Keep the original projection and filters, even when they require the Paimon reader.

.. code-block:: cpp

    // scan_context and read_context are the original requests.
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableScan> scan,
                           TableScan::CreateForExternalRead(std::move(scan_context)));
    PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<Plan> plan, scan->CreatePlan());
    std::vector<std::unique_ptr<SplitReadDescriptor>> descriptors;
    for (std::size_t i = 0; i < plan->Splits().size(); ++i) {
        PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<SplitReadDescriptor> descriptor,
                               SplitReadDescriptor::Describe(*plan, i, *read_context));
        descriptors.push_back(std::move(descriptor));
    }

Inspect all routes before reading. ``SDK_PLAN`` keeps the entire plan in Paimon.
``SDK_SPLIT`` requires Paimon for that split. A reader that cannot mix routes
can use Paimon for the whole plan. Use the original, matching request for fallback.
An SDK route does not make a mismatched request valid. Propagate errors.

``RAW`` currently covers unfiltered, unpartitioned append snapshots with managed
Parquet files and a single flat writer schema. Preserve all rows, including duplicates.
For each entry of ``Files()``, resolve ``WriterSchema(file.schema_id)`` and match requested
field IDs to the ``paimon.id`` metadata in its Arrow schema. Preserve the projection order.
Check the actual file size, row count, types and nullability. Reject conflicting,
duplicate or partially missing field IDs. For files with no field IDs,
require an unambiguous match to the writer's column names and layout. Never use the
projection index as a file column index.

The descriptor owns the returned views. Release each exported Arrow schema once
according to the Arrow C Data Interface. The descriptor does not pin the files, read
Parquet footers or reauthorize the supplied schema. Keep the snapshot and storage
binding valid for the duration of the read.

Interface
=========

.. doxygenclass:: paimon::TableScan
   :members:
   :undoc-members:

.. doxygenclass:: paimon::SplitReadDescriptor
   :members:

.. doxygenclass:: paimon::ScanContextBuilder
   :members:
   :undoc-members:

.. doxygenclass:: paimon::ScanContext
   :members:
   :undoc-members:

.. doxygenclass:: paimon::Plan
   :members:
   :undoc-members:

.. doxygenclass:: paimon::Split
   :members:
   :undoc-members:

.. doxygenclass:: paimon::DataSplit
   :members:
   :undoc-members:

.. doxygenclass:: paimon::ScanFilter
   :members:
   :undoc-members:
