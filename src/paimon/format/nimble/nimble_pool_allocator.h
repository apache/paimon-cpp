/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <new>
#include <string>
#include <vector>

#include "paimon/memory/memory_pool.h"

namespace paimon::nimble {

/// A standard allocator over a paimon MemoryPool, so containers of the writer count their memory
/// in the pool the caller gives the writer builder. Like std::allocator, a failed allocation
/// throws std::bad_alloc, whether MemoryPool::Malloc() throws it or returns nullptr; the writer
/// converts it to Status::OutOfMemory. The pool must outlive every container using the allocator.
template <typename T>
class PoolAllocator {
 public:
    using value_type = T;

    explicit PoolAllocator(MemoryPool* pool) noexcept : pool_(pool) {}

    template <typename U>
    PoolAllocator(const PoolAllocator<U>& other) noexcept  // NOLINT(google-explicit-constructor)
        : pool_(other.pool()) {}

    T* allocate(std::size_t n) {
        void* p = pool_->Malloc(static_cast<uint64_t>(n * sizeof(T)));
        if (p == nullptr && n > 0) {
            throw std::bad_alloc();
        }
        return static_cast<T*>(p);
    }

    void deallocate(T* p, std::size_t n) noexcept {
        pool_->Free(p, static_cast<uint64_t>(n * sizeof(T)));
    }

    MemoryPool* pool() const noexcept {
        return pool_;
    }

    template <typename U>
    bool operator==(const PoolAllocator<U>& other) const noexcept {
        return pool_ == other.pool();
    }

    template <typename U>
    bool operator!=(const PoolAllocator<U>& other) const noexcept {
        return pool_ != other.pool();
    }

 private:
    MemoryPool* pool_;
};

/// A vector whose elements are allocated from a MemoryPool.
template <typename T>
using PoolVector = std::vector<T, PoolAllocator<T>>;

/// A byte string allocated from a MemoryPool, for batch-appending contiguous bytes: append() copies
/// a value as one block, where inserting a range into a PoolVector<char> goes through iterator code
/// that is slow unoptimized. Growing the string still copies its contents.
using PoolString = std::basic_string<char, std::char_traits<char>, PoolAllocator<char>>;

}  // namespace paimon::nimble
