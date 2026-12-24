<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# Apache Paimon C++ Code Style Guide

This document defines the coding conventions for the Paimon C++ project. All pull requests are expected to follow these rules. Automated tooling (clang-format, clang-tidy, cpplint, pre-commit) enforces many of them.

For design and testing decisions, see the [Development Guidelines](development-guidelines.md).
For setup, validation commands, and the pull request checklist, see the
[Contributing Guide](../CONTRIBUTING.md).

---

## Language Standard

- The implementation builds with **C++20**.
- Public headers under `include/paimon/` must compile as **C++17**. Use the Arrow
  C Data Interface for public Arrow types.
- The **x86_64** and **aarch64** architectures are supported. Do not assume a specific
  architecture.
- Never rely on the signedness of plain `char`. It is
  [implementation defined](https://gcc.gnu.org/onlinedocs/gcc/Characters-implementation.html),
  is fixed by the target ABI rather than by the architecture as such (the AArch64 and
  x86-64 psABIs disagree), and can be flipped with
  `-fsigned-char` / `-funsigned-char`. Use `int8_t` or `uint8_t` when the signedness of a
  byte matters, and keep `char` for text.
- Converting a floating point value to an integer type is
  [undefined behavior](https://en.cppreference.com/w/cpp/language/implicit_conversion) unless the
  truncated value is representable in the target type; `NaN` and the infinities never are. Check
  the value for finiteness and range first, then apply an explicit policy — reject it or saturate
  it. Do not rely on what a given architecture happens to produce, and do not let a test reach the
  conversion with an unrepresentable value: Clang's `-fsanitize=float-cast-overflow` reports it.
  `NumericPrimitiveCastExecutor::JavaFloatingToIntegerCast` implements the policy Paimon uses,
  which is the one Java applies: `NaN` becomes 0, and an out of range value saturates at the int32
  bounds, or the int64 bounds for a BIGINT destination, and is then narrowed to the target width by
  keeping the low bits. The narrowing is why `300.9` converts to 44 as a TINYINT — the low byte of
  300 — and saturating first is why `MAX_FLOAT` converts to -1 rather than to 127.

---

## Integer Types

Use **fixed-width integer types** from `<cstdint>`. Do **not** use plain `int`, `long`, `short`, or `unsigned`.

| Use | Instead of |
|-----|-----------|
| `int8_t` / `uint8_t` | `char` (for numeric data) |
| `int16_t` / `uint16_t` | `short` |
| `int32_t` / `uint32_t` | `int` / `unsigned int` |
| `int64_t` / `uint64_t` | `long` / `long long` |

**Exception**: Loop variables iterating over small, bounded ranges (e.g. `for (int32_t i = 0; i < n; ++i)`) must still use `int32_t`, not `int`.

---

## Formatting

Formatting is based on **Google C++ Style** with the following overrides (defined in `.clang-format`):

| Setting | Value |
|---------|-------|
| `ColumnLimit` | 100 |
| `IndentWidth` | 4 |
| `AccessModifierOffset` | -3 |
| `AllowShortFunctionsOnASingleLine` | Empty |

### Control Flow Braces

Use braces for every `if` and `else` body, even when it contains only one statement:

```cpp
if (rows.empty()) {
    return Status::OK();
} else {
    return WriteRows(rows);
}
```

---

## Naming Conventions

| Category | Style | Example |
|----------|-------|---------|
| Class / Struct | PascalCase | `TableScan`, `FileUtils` |
| Method | PascalCase | `CreatePlan()`, `ReadFile()` |
| Member variable | snake_case with trailing `_` | `schema_id_`, `commit_user_` |
| Local variable / parameter | snake_case | `table_path`, `json_str` |
| Constant (new code) | `k` prefix + PascalCase | `kFieldVersion`, `kMaxRetryCount` |
| Constant (existing code) | Match surrounding style | `FIELD_VERSION` if that is the local convention |
| Namespace | lowercase | `paimon`, `paimon::test` |
| File name | snake_case | `table_scan.cpp`, `file_utils.h` |
| Test file | `*_test.cpp` next to source | `table_scan_test.cpp` |

---

## Function Declarations and Parameter Order

- Write parameter names in function declarations so readers can understand each argument.
- Put input parameters before output parameters.
- Use non-const pointers (`T*`) for output and input/output parameters. Do not use non-const
  references (`T&`) for these parameters. Document whether `nullptr` is allowed.
- When adding a business parameter, put it before trailing context parameters such as `pool`
  and `executor`, while keeping output parameters last. Keep the order consistent across related
  interfaces and their implementations.

```cpp
Status ReadOffsets(const std::string& path, int64_t limit, MemoryPool* pool,
                   std::vector<int64_t>* offsets);
```

Choose parameter types according to the [ownership conventions](#smart-pointers--memory).
For when to introduce defaults and overloads, see the
[Development Guidelines](development-guidelines.md#default-arguments-and-overloads).

---

## File Layout

### License Header

Project-authored source and documentation files **must** start with the Apache 2.0 license header.
For copied or adapted external code, follow the
[attribution requirements](../CONTRIBUTING.md#external-code-attribution).

```cpp
/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
```

### Header Guard

Use `#pragma once`. Do **not** use `#ifndef` / `#define` guards.

### Include Order

Group includes in the following order, separated by blank lines:

1. **Corresponding header** — e.g. `snapshot.cpp` includes `paimon/core/snapshot.h` first.
2. **C standard headers** — `<cstdint>`, `<cstring>`, etc.
3. **C++ standard headers** — `<string>`, `<vector>`, `<memory>`, etc.
4. **Third-party headers** — `fmt/format.h`, `rapidjson/document.h`, etc.
5. **Project headers** — `paimon/status.h`, `paimon/result.h`, etc.

### Namespace

All code lives inside `namespace paimon { }`. Close with a comment:

```cpp
namespace paimon {
// ...
}  // namespace paimon
```

Test code uses `namespace paimon::test`.

---

## Error Handling

### `Status` / `Result<T>` — No Exceptions

All fallible functions return `Status` (no value) or `Result<T>` (with value). **Exceptions are not used** for error propagation in production code.

### Error Propagation Macros

| Macro | Purpose |
|-------|---------|
| `PAIMON_RETURN_NOT_OK(status)` | Propagate a `Status` error |
| `PAIMON_ASSIGN_OR_RAISE(lhs, rexpr)` | Extract value from `Result<T>`, return on error |
| `PAIMON_RETURN_NOT_OK_FROM_ARROW(arrow_status)` | Bridge Apache Arrow `Status` |
| `PAIMON_ASSIGN_OR_RAISE_FROM_ARROW(lhs, rexpr)` | Bridge Apache Arrow `Result` |

### `PAIMON_ASSIGN_OR_RAISE` and `PAIMON_ASSIGN_OR_RAISE_FROM_ARROW` — Always Use Explicit Types

```cpp
// ✅ Good — explicit type
PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<TableScan> scan,
                       TableScan::Create(std::move(ctx)));

// ❌ Bad — auto
PAIMON_ASSIGN_OR_RAISE(auto scan, TableScan::Create(std::move(ctx)));
```

If you need a `shared_ptr` from a function returning `unique_ptr`, write the target type directly — the macro already moves:

```cpp
PAIMON_ASSIGN_OR_RAISE(std::shared_ptr<T> ret, FuncReturningUniquePtr());
```

---

## Class Design

### Factory Pattern — `static Create()` + Private Constructor

When construction can fail, use a factory method:

```cpp
class TableScan {
 public:
    static Result<std::unique_ptr<TableScan>> Create(std::unique_ptr<ScanContext> context);
    ~TableScan() = default;

 private:
    explicit TableScan(std::unique_ptr<ScanContext> context);
};
```

- `Create()` returns `Result<std::unique_ptr<T>>`.
- The private constructor does only trivial member assignment.
- All fallible initialization goes in `Create()`, **after** construction.
- If construction cannot fail (POD, data-only classes), a public constructor is fine.

### Member Initialization

- Give default-constructible structs and classes an explicit initial state. Initialize scalar
  members in their declarations or in every constructor that can create the object.
- A default value must represent a meaningful state. Require business-critical inputs through a
  constructor or `Create()` rather than supplying a placeholder solely to allow default construction.

```cpp
struct ReadRange {
    int64_t offset = 0;
    int64_t length = 0;
};
```

### Utility Classes

Static-only utility classes delete their constructors and deconstructors:

```cpp
class StringUtils {
 public:
    StringUtils() = delete;
    ~StringUtils() = delete;

    static std::vector<std::string> Split(const std::string& s, char delim);
    // ...
};
```

### Interface Classes

Pure-virtual base classes use a virtual default destructor:

```cpp
virtual ~ClassName() = default;
```

---

## Smart Pointers & Memory

- Prefer `std::unique_ptr` for sole ownership.
- Use `std::shared_ptr` only when shared ownership is genuinely needed.
- **No raw `new` / `delete`** except inside factory `Create()` methods that call a private constructor.
- Use `std::optional<T>` for optional values.
- Use `ScopeGuard` (in `src/paimon/common/utils/`) for RAII cleanup.

### Parameter Types and Ownership

Express whether an argument is borrowed, transferred, or shared:

| Relationship | Parameter convention |
|--------------|----------------------|
| Borrow a required input object | A reference, usually `const T&` for read-only access |
| Borrow an optional input object | A pointer, usually `const T*` for read-only access; document `nullptr` |
| Transfer sole ownership | `std::unique_ptr<T>` by value |
| Retain shared ownership | `std::shared_ptr<T>` by value |

Match established pointer or reference conventions in the interface when borrowing input parameters,
and document whether a pointer may be null. A borrowed argument must remain alive for the entire use,
including asynchronous work. Do not introduce a `shared_ptr` merely to pass a borrowed object.

Pass complex objects by `const T&` when only reading them. Accept them by value when the function
needs a deliberate copy or consumes the value, moving it into retained storage when appropriate.
Avoid redundant conversions and temporary ownership wrappers; use the required target type
directly when a project macro already performs the move or conversion.

### Checked Class-Pointer Casts

Include `paimon/common/utils/checked_cast.h` and use the Paimon cast helpers for conversions
between class pointers:

- Use `checked_pointer_cast<T>` instead of `std::static_pointer_cast<T>` for `std::shared_ptr`
  and `std::unique_ptr` conversions.
- Use `checked_cast<T*>` instead of `static_cast<T*>` for raw-pointer casts within a polymorphic
  class hierarchy.
- Do not call `arrow::internal::checked_cast` or
  `arrow::internal::checked_pointer_cast` directly.

```cpp
#include "paimon/common/utils/checked_cast.h"

std::shared_ptr<arrow::StructArray> struct_array =
    checked_pointer_cast<arrow::StructArray>(array);
arrow::StringBuilder* string_builder = checked_cast<arrow::StringBuilder*>(builder);
```

The helpers use Arrow's debug-checked implementation: casts are dynamic in debug builds and
static in release builds. They therefore express an internal type invariant; they do not validate
recoverable runtime input. For data originating from files, schemas, C Data Interface imports, or
other external boundaries, check for null and validate the Arrow type before casting:

```cpp
if (!array || array->type_id() != arrow::Type::STRUCT) {
    return Status::Invalid("expected a struct array");
}
auto struct_array = checked_pointer_cast<arrow::StructArray>(array);
```

Do not add a null check after `checked_pointer_cast` as a substitute for runtime type validation;
such a check detects a mismatched type only in debug builds. Use `dynamic_cast` and check its
result when cast failure is an expected runtime branch and no explicit type discriminator is
available.

These helpers do not apply to non-polymorphic pointer conversions such as `void*` callback
contexts, raw byte buffers, C FFI handles, or other opaque storage. Keep the appropriate explicit
cast for those cases.

---

## Comments & Documentation

- Use `///` (Doxygen) for classes and public methods.
- Use `@param` and `@return` for parameters and return values.
- Explain non-obvious boolean meanings, map keys and values, units, null or empty return values,
  and ownership or lifetime requirements in the interface contract.
- Explain the reason for a surprising implementation or workaround, including any constraint
  that a future change must preserve.
- Do **not** comment obvious code.
- Explanatory comments go **above** the line, not at the end. Use the parameter labels below
  when a comment needs to identify an argument at a call site.

```cpp
/// Create a scan plan from the current snapshot.
///
/// @param snapshot_id The snapshot to scan.
/// @return A Plan on success, or an error Status.
Result<std::shared_ptr<Plan>> CreatePlan(int64_t snapshot_id);
```

### Call-Site Parameter Labels

When a literal or sentinel argument is unclear at the call site, use `/*parameter_name=*/`
immediately before it. Match the name in the declaration:

```cpp
CreateReader(path, /*enable_prefetch=*/true, pool);
```

### TODO Comments

TODOs are allowed but **must** include an author tag:

```cpp
// TODO(alice): Support changelog manifest list size validation
```

---

## String Formatting

Use `fmt::format()` for string formatting. Do **not** concatenate with `std::to_string()` + `+`.

```cpp
// ✅ Good
auto msg = fmt::format("Snapshot {} not found in {}", snapshot_id, path);

// ❌ Bad
auto msg = "Snapshot " + std::to_string(snapshot_id) + " not found in " + path;
```

---

## Public API Visibility

Mark all public API symbols with `PAIMON_EXPORT`:

```cpp
class PAIMON_EXPORT Timestamp { ... };
```

---

## Reuse Existing Utilities

Before writing new helper code, check whether the project already provides what you need. The tables below list the most commonly used utilities.

### General Utilities (`src/paimon/common/utils/`)

| Class | Purpose |
|-------|---------|
| `StringUtils` | Split, Replace, StartsWith, EndsWith, Trim, etc. |
| `ObjectUtils` | Collection helpers (ContainsAll, etc.) |
| `DateTimeUtils` | Date / time conversions |
| `RapidJsonUtil` | JSON serialization / deserialization |
| `StreamUtils` | Stream read / write helpers |
| `OptionsUtils` | Configuration parsing |
| `PathUtil` | Path joining and manipulation |
| `Preconditions` | Precondition checks |
| `ScopeGuard` | RAII cleanup guard |
| `BloomFilter` / `BloomFilter64` | Bloom filters |
| `MurmurHashUtils` | Hashing |
| `CRC32C` | Checksums |
| `BitSet` | Bit set |
| `RoaringBitmap32` / `RoaringBitmap64` | Roaring bitmaps |
| `SerializationUtils` | Serialization helpers |
| `DataConverterUtils` | Data conversion |
| `DecimalUtils` | Decimal arithmetic |
| `FieldTypeUtils` | Field type helpers |
| `BinPacking` | Bin-packing algorithm |
| `ConcurrentHashMap` | Thread-safe hash map |
| `ThreadsafeQueue` | Thread-safe queue |
| `LinkedHashMap` | Insertion-ordered hash map |
| `LongCounter` | Atomic counter |
| `UUID` | UUID generation |

### Arrow Utilities (`src/paimon/common/utils/arrow/`)

| File | Purpose |
|------|---------|
| `ArrowUtils` | Arrow format helpers |
| `MemUtils` | Arrow memory helpers |
| `status_utils.h` | Arrow ↔ Paimon status bridge macros |

### Core Utilities (`src/paimon/core/utils/`)

| Class | Purpose |
|-------|---------|
| `FileUtils` | File listing, version file operations |
| `FileStorePathFactory` | Path factory for data / manifest files |
| `SnapshotManager` | Snapshot management |
| `TagManager` | Tag management |
| `BranchManager` | Branch management |
| `PartitionPathUtils` | Partition path helpers |
| `FieldMapping` | Field mapping |
| `FieldsComparator` | Field comparison |
| `PrimaryKeyTableUtils` | Primary-key table helpers |

### Concurrency (`src/paimon/common/executor/`)

| Function | Purpose |
|----------|---------|
| `CollectAll()` | Collect results from multiple futures |
| `Wait()` | Wait for multiple void futures |

### Testing Utilities (`src/paimon/testing/utils/`)

| Class | Purpose |
|-------|---------|
| `TestHelper` | End-to-end helper: create tables, write & commit data, scan & read results |
| `DataGenerator` | Generate `RecordBatch` data, split by partition/bucket, extract partial rows |
| `BinaryRowGenerator` | Generate `BinaryRow`, `InternalRow`, `SimpleStats`, and `BinaryArray` for tests |
| `KeyValueChecker` | Assert expected vs. actual `KeyValue` results in primary-key table tests |
| `ReadResultCollector` | Collect `KeyValue` or Arrow `ChunkedArray` results from a `BatchReader` |
| `DictArrayConverter` | Convert Arrow dictionary-encoded arrays to plain arrays |
| `UniqueTestDirectory` | RAII helper that creates a unique temp directory and cleans it up on destruction |
| `TimezoneGuard` | RAII guard that sets `TZ` environment variable and restores it on destruction |
| `IOExceptionHelper` | Inject I/O errors via `IOHook` for fault-injection testing |
| `CountingRoutingCache` | `Cache` routing by `CacheKind` to a per-kind `LruCache`, counting gets and supplier calls overall and per kind |
| `DeletionVectorTestHelper` | Express row-level deletes the way an external engine does: write a deletion vector index file and commit it as an index-only commit message |
| `GatedAsyncInputStream` | `InputStream` wrapper holding `ReadAsync` callbacks until `ReleaseAll()`, so a test can observe a cache while its fetches are in flight |
| `BuildTestSnapshot()` | Build a `Snapshot` from an id and optional uuid, filling in every other field |
| `VariantTestData` | Build variant test data, including an Arrow `StructArray` batch |
| `testharness.h` | Status and Result assertion macros; see [Testing](#testing) |

### Mock Objects (`src/paimon/testing/mock/`)

| Class | Purpose |
|-------|---------|
| `MockFileSystem` / `MockFileSystemFactory` | Mock file system and its factory for unit tests |
| `MockFileFormat` / `MockFileFormatFactory` | Mock file format and its factory |
| `MockFormatReaderBuilder` / `MockFormatWriterBuilder` | Mock reader/writer builders |
| `MockFormatWriter` / `MockFileBatchReader` | Mock format writer and batch reader |
| `MockIndexPathFactory` | Mock index path factory |
| `MockKeyValueDataFileRecordReader` | Mock key-value data file reader holding in-memory data |
| `MockStatsExtractor` | Mock statistics extractor |
| `MockInputStream` / `MockOutputStream` | No-op I/O doubles: reads and writes report zero bytes and `ReadAsync` completes inline |
| `MockVersionManagedCatalog` | Mock `Catalog` that also implements `VersionManagedCatalog` and records every commit call |
| `MockGlobalIndexReader` | Mock `GlobalIndexReader`, constructed with or without search support |
| `MockSearchFileIndex` | File index backend with configured matches in search order; applies pre-filters before limits and returns vector scores aligned with ascending file-local row positions |
| `MockSearchFileIndexer` / `MockSearchFileIndexReader` | Mock `FileIndexer` and `FileIndexReader` serving those configured scored rows |
| `MockFullTextSearchFileIndexFactory` / `MockVectorSearchFileIndexFactory` | Mock `FileIndexerFactory` for the full-text and vector search index types |
| `OptionsCheckingMockSearchFileIndexFactory` | Reuses the mock search backend while requiring the exact options supplied to its factory |

---

## Testing

- Test files live **next to** the source file they test, named `*_test.cpp`.
- Use **Google Test** (`gtest`).
- Test classes go in `namespace paimon::test`.
- Name suites after the component or behavior under test, and test cases after the scenario and
  expected behavior. For example, `ReadAheadCacheTest.EmptyReadDoesNotFetch` describes what fails.
- Use the macros from `paimon/testing/utils/testharness.h` for `Status` and `Result<T>` checks:

  | Macro | Purpose |
  |-------|---------|
  | `ASSERT_OK(expr)` | Require successful `Status` or `Result<T>` |
  | `ASSERT_OK_AND_ASSIGN(lhs, rexpr)` | Require success and extract a `Result<T>` value |
  | `ASSERT_NOK(expr)` | Require failure when the reason is not relevant to the test |
  | `ASSERT_NOK_WITH_MSG(expr, message)` | Require failure with the expected message substring |

- For error cases, check the specific failure reason, normally with `ASSERT_NOK_WITH_MSG`, so
  an unrelated error does not make the test pass. Check the status code too when it is part of
  the contract being tested.
- **Prefer `ASSERT_*` over `EXPECT_*`** — `ASSERT_*` stops the test immediately on failure, preventing cascading errors.
  - **Exception**: `ASSERT_*` cannot return from a non-void helper. Use `EXPECT_*` only when it is
    safe to continue, or return `Status` / `Result<T>` and assert success in the test. Do not
    access a failed `Result<T>` after a nonfatal assertion.

For test coverage and asynchronous or sanitizer regressions, see
[Effective Regression Tests](development-guidelines.md#effective-regression-tests).

---

## Tooling

See [Development Setup](../CONTRIBUTING.md#development-setup) for installing and running pre-commit
hooks. The sections below describe the static analysis conventions.

### clang-tidy

Static analysis is configured in `.clang-tidy`. Key enabled check groups:

- `bugprone-*` — Common bug patterns. These are listed one check at a time rather than enabled as a wildcard, so a new upstream `bugprone` check never turns itself on.
- `misc-misleading-identifier`, `misc-homoglyph` — The only two `misc` checks enabled; the rest of `misc-*` is off.
- `google-*` — Google style checks, except `google-default-arguments`.
- `modernize-*` — C++ modernization suggestions, except `modernize-return-braced-init-list`, `modernize-avoid-c-arrays`, `modernize-use-trailing-return-type`, `modernize-use-nodiscard` and `modernize-pass-by-value`.
- `clang-analyzer-*` — Clang static analyzer, except the `clang-analyzer-alpha*` checkers and `clang-analyzer-cplusplus.NewDeleteLeaks`.
- `clang-diagnostic-*` — Compiler diagnostics, except `clang-diagnostic-global-constructors` and `clang-diagnostic-sign-compare`.
