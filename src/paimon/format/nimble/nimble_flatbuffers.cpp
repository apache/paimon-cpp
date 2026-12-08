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

#include "paimon/format/nimble/nimble_flatbuffers.h"

#include <algorithm>

namespace paimon::nimble {

namespace {

constexpr uint32_t kFileIdentifierLength = 4;

uint16_t FieldToVOffset(int32_t field) {
    return static_cast<uint16_t>(4 + 2 * field);
}

}  // namespace

Result<FlatTable> FlatTable::GetRoot(std::string_view buffer) {
    if (buffer.size() < sizeof(uint32_t)) {
        return Status::Invalid("corrupt Nimble metadata: flatbuffer of ", buffer.size(),
                               " bytes is too small");
    }
    uint32_t root = 0;
    std::memcpy(&root, buffer.data(), sizeof(root));
    return Make(buffer, root);
}

bool FlatTable::HasIdentifier(std::string_view buffer, std::string_view identifier) {
    return identifier.size() == kFileIdentifierLength &&
           buffer.size() >= sizeof(uint32_t) + kFileIdentifierLength &&
           std::memcmp(buffer.data() + sizeof(uint32_t), identifier.data(),
                       kFileIdentifierLength) == 0;
}

Result<FlatTable> FlatTable::Make(std::string_view buffer, uint64_t table_pos) {
    if (table_pos + sizeof(int32_t) > buffer.size()) {
        return Status::Invalid("corrupt Nimble metadata: table offset ", table_pos,
                               " is out of bounds");
    }
    int32_t soffset = 0;
    std::memcpy(&soffset, buffer.data() + table_pos, sizeof(soffset));
    const int64_t vtable_pos = static_cast<int64_t>(table_pos) - soffset;
    if (vtable_pos < 0 ||
        static_cast<uint64_t>(vtable_pos) + 2 * sizeof(uint16_t) > buffer.size()) {
        return Status::Invalid("corrupt Nimble metadata: vtable offset is out of bounds");
    }
    uint16_t vtable_size = 0;
    std::memcpy(&vtable_size, buffer.data() + vtable_pos, sizeof(vtable_size));
    if (vtable_size < 2 * sizeof(uint16_t) || (vtable_size & 1) != 0 ||
        static_cast<uint64_t>(vtable_pos) + vtable_size > buffer.size()) {
        return Status::Invalid("corrupt Nimble metadata: invalid vtable size ", vtable_size);
    }
    uint16_t object_size = 0;
    std::memcpy(&object_size, buffer.data() + vtable_pos + sizeof(uint16_t), sizeof(object_size));
    if (table_pos + object_size > buffer.size()) {
        return Status::Invalid("corrupt Nimble metadata: table exceeds the buffer");
    }
    return FlatTable(buffer, static_cast<uint32_t>(table_pos), static_cast<uint32_t>(vtable_pos),
                     vtable_size);
}

Status FlatTable::CheckRange(uint64_t pos, uint64_t size) const {
    if (pos > buffer_.size() || size > buffer_.size() - pos) {
        return Status::Invalid("corrupt Nimble metadata: range [", pos, ", ", pos + size,
                               ") exceeds flatbuffer of ", buffer_.size(), " bytes");
    }
    return Status::OK();
}

Result<std::optional<uint32_t>> FlatTable::FieldPosition(int32_t field) const {
    const uint16_t voffset = FieldToVOffset(field);
    if (voffset + sizeof(uint16_t) > vtable_size_) {
        return std::optional<uint32_t>();
    }
    uint16_t field_offset = 0;
    std::memcpy(&field_offset, buffer_.data() + vtable_pos_ + voffset, sizeof(field_offset));
    if (field_offset == 0) {
        return std::optional<uint32_t>();
    }
    const uint64_t pos = static_cast<uint64_t>(table_pos_) + field_offset;
    PAIMON_RETURN_NOT_OK(CheckRange(pos, 0));
    return std::optional<uint32_t>(static_cast<uint32_t>(pos));
}

Result<uint32_t> FlatTable::FollowOffsetAt(uint32_t pos) const {
    PAIMON_RETURN_NOT_OK(CheckRange(pos, sizeof(uint32_t)));
    uint32_t offset = 0;
    std::memcpy(&offset, buffer_.data() + pos, sizeof(offset));
    const uint64_t target = static_cast<uint64_t>(pos) + offset;
    PAIMON_RETURN_NOT_OK(CheckRange(target, 0));
    return static_cast<uint32_t>(target);
}

Result<std::optional<uint32_t>> FlatTable::FollowOffset(int32_t field) const {
    PAIMON_ASSIGN_OR_RAISE(std::optional<uint32_t> pos, FieldPosition(field));
    if (!pos) {
        return std::optional<uint32_t>();
    }
    PAIMON_ASSIGN_OR_RAISE(uint32_t target, FollowOffsetAt(*pos));
    return std::optional<uint32_t>(target);
}

Result<std::optional<std::pair<uint32_t, uint32_t>>> FlatTable::VectorPosition(
    int32_t field, uint32_t elem_size) const {
    using VectorInfo = std::optional<std::pair<uint32_t, uint32_t>>;
    PAIMON_ASSIGN_OR_RAISE(std::optional<uint32_t> pos, FollowOffset(field));
    if (!pos) {
        return VectorInfo();
    }
    PAIMON_RETURN_NOT_OK(CheckRange(*pos, sizeof(uint32_t)));
    uint32_t count = 0;
    std::memcpy(&count, buffer_.data() + *pos, sizeof(count));
    const uint32_t data = *pos + static_cast<uint32_t>(sizeof(uint32_t));
    PAIMON_RETURN_NOT_OK(CheckRange(data, static_cast<uint64_t>(count) * elem_size));
    return VectorInfo(std::make_pair(data, count));
}

Result<std::optional<FlatTable>> FlatTable::GetTable(int32_t field) const {
    PAIMON_ASSIGN_OR_RAISE(std::optional<uint32_t> pos, FollowOffset(field));
    if (!pos) {
        return std::optional<FlatTable>();
    }
    PAIMON_ASSIGN_OR_RAISE(FlatTable table, Make(buffer_, *pos));
    return std::optional<FlatTable>(table);
}

Result<std::optional<std::string_view>> FlatTable::GetString(int32_t field) const {
    return GetBytes(field);
}

Result<std::optional<std::string_view>> FlatTable::GetBytes(int32_t field) const {
    using VectorInfo = std::optional<std::pair<uint32_t, uint32_t>>;
    PAIMON_ASSIGN_OR_RAISE(VectorInfo vec, VectorPosition(field, 1));
    if (!vec) {
        return std::optional<std::string_view>();
    }
    return std::optional<std::string_view>(buffer_.substr(vec->first, vec->second));
}

Result<std::optional<std::vector<FlatTable>>> FlatTable::GetTableVector(int32_t field) const {
    using VectorInfo = std::optional<std::pair<uint32_t, uint32_t>>;
    PAIMON_ASSIGN_OR_RAISE(VectorInfo vec, VectorPosition(field, sizeof(uint32_t)));
    if (!vec) {
        return std::optional<std::vector<FlatTable>>();
    }
    std::vector<FlatTable> tables;
    tables.reserve(vec->second);
    for (uint32_t i = 0; i < vec->second; ++i) {
        PAIMON_ASSIGN_OR_RAISE(uint32_t target,
                               FollowOffsetAt(vec->first + i * static_cast<uint32_t>(4)));
        PAIMON_ASSIGN_OR_RAISE(FlatTable table, Make(buffer_, target));
        tables.push_back(table);
    }
    return std::optional<std::vector<FlatTable>>(std::move(tables));
}

Result<std::optional<std::vector<std::string_view>>> FlatTable::GetStringVector(
    int32_t field) const {
    using VectorInfo = std::optional<std::pair<uint32_t, uint32_t>>;
    PAIMON_ASSIGN_OR_RAISE(VectorInfo vec, VectorPosition(field, sizeof(uint32_t)));
    if (!vec) {
        return std::optional<std::vector<std::string_view>>();
    }
    std::vector<std::string_view> strings;
    strings.reserve(vec->second);
    for (uint32_t i = 0; i < vec->second; ++i) {
        PAIMON_ASSIGN_OR_RAISE(uint32_t target,
                               FollowOffsetAt(vec->first + i * static_cast<uint32_t>(4)));
        PAIMON_RETURN_NOT_OK(CheckRange(target, sizeof(uint32_t)));
        uint32_t length = 0;
        std::memcpy(&length, buffer_.data() + target, sizeof(length));
        PAIMON_RETURN_NOT_OK(CheckRange(static_cast<uint64_t>(target) + 4, length));
        strings.push_back(buffer_.substr(target + 4, length));
    }
    return std::optional<std::vector<std::string_view>>(std::move(strings));
}

FlatBuilder::FlatBuilder() : buf_(1024), head_(buf_.size()) {}

void FlatBuilder::Grow(size_t needed) {
    if (head_ >= needed) {
        return;
    }
    const size_t size = Size();
    size_t capacity = std::max<size_t>(buf_.size() * 2, 1024);
    while (capacity - size < needed) {
        capacity *= 2;
    }
    std::vector<uint8_t> grown(capacity);
    std::memcpy(grown.data() + capacity - size, buf_.data() + head_, size);
    buf_ = std::move(grown);
    head_ = capacity - size;
}

void FlatBuilder::PushBytes(const void* data, size_t size) {
    Grow(size);
    head_ -= size;
    if (size > 0) {
        std::memcpy(buf_.data() + head_, data, size);
    }
}

void FlatBuilder::PushZeros(size_t size) {
    Grow(size);
    head_ -= size;
    std::memset(buf_.data() + head_, 0, size);
}

void FlatBuilder::Align(size_t elem_size) {
    min_align_ = std::max(min_align_, elem_size);
    const size_t padding = (~static_cast<size_t>(Size()) + 1) & (elem_size - 1);
    PushZeros(padding);
}

void FlatBuilder::PreAlign(size_t len, size_t alignment) {
    if (alignment == 0) {
        return;
    }
    min_align_ = std::max(min_align_, alignment);
    const size_t padding = (~(static_cast<size_t>(Size()) + len) + 1) & (alignment - 1);
    PushZeros(padding);
}

uint32_t FlatBuilder::ReferTo(Offset offset) {
    Align(sizeof(uint32_t));
    return Size() - offset + static_cast<uint32_t>(sizeof(uint32_t));
}

void FlatBuilder::StartVector(size_t count, size_t elem_size, size_t alignment) {
    PreAlign(count * elem_size, sizeof(uint32_t));
    PreAlign(count * elem_size, alignment);
}

FlatBuilder::Offset FlatBuilder::EndVector(size_t count) {
    PushScalar<uint32_t>(static_cast<uint32_t>(count));
    return Size();
}

FlatBuilder::Offset FlatBuilder::CreateString(std::string_view value) {
    PreAlign(value.size() + 1, sizeof(uint32_t));
    PushZeros(1);
    PushBytes(value.data(), value.size());
    PushScalar<uint32_t>(static_cast<uint32_t>(value.size()));
    return Size();
}

FlatBuilder::Offset FlatBuilder::CreateBytes(std::string_view value) {
    StartVector(value.size(), 1, 1);
    PushBytes(value.data(), value.size());
    return EndVector(value.size());
}

FlatBuilder::Offset FlatBuilder::CreateOffsetVector(const std::vector<Offset>& offsets) {
    StartVector(offsets.size(), sizeof(uint32_t), sizeof(uint32_t));
    for (size_t i = offsets.size(); i > 0; --i) {
        const uint32_t relative = ReferTo(offsets[i - 1]);
        PushBytes(&relative, sizeof(relative));
    }
    return EndVector(offsets.size());
}

FlatBuilder::Offset FlatBuilder::CreateStringVector(const std::vector<std::string>& values) {
    std::vector<Offset> offsets;
    offsets.reserve(values.size());
    for (const std::string& value : values) {
        offsets.push_back(CreateString(value));
    }
    return CreateOffsetVector(offsets);
}

void FlatBuilder::StartTable() {
    fields_.clear();
    max_voffset_ = 0;
    table_start_ = Size();
}

void FlatBuilder::TrackField(int32_t field, uint32_t offset) {
    const uint16_t voffset = FieldToVOffset(field);
    fields_.emplace_back(voffset, offset);
    max_voffset_ = std::max(max_voffset_, voffset);
}

void FlatBuilder::AddOffset(int32_t field, Offset offset) {
    if (offset == 0) {
        return;
    }
    const uint32_t relative = ReferTo(offset);
    PushBytes(&relative, sizeof(relative));
    TrackField(field, Size());
}

FlatBuilder::Offset FlatBuilder::EndTable() {
    PushScalar<int32_t>(0);
    const uint32_t table_offset = Size();
    const auto vtable_size = static_cast<uint16_t>(
        std::max<uint32_t>(max_voffset_ + sizeof(uint16_t), 2 * sizeof(uint16_t)));
    PushZeros(vtable_size);
    const auto object_size = static_cast<uint16_t>(table_offset - table_start_);
    std::memcpy(buf_.data() + head_, &vtable_size, sizeof(vtable_size));
    std::memcpy(buf_.data() + head_ + sizeof(uint16_t), &object_size, sizeof(object_size));
    for (const auto& [voffset, field_offset] : fields_) {
        const auto relative = static_cast<uint16_t>(table_offset - field_offset);
        std::memcpy(buf_.data() + head_ + voffset, &relative, sizeof(relative));
    }
    const uint32_t vtable_offset = Size();
    const int32_t soffset =
        static_cast<int32_t>(vtable_offset) - static_cast<int32_t>(table_offset);
    std::memcpy(buf_.data() + buf_.size() - table_offset, &soffset, sizeof(soffset));
    fields_.clear();
    max_voffset_ = 0;
    return table_offset;
}

void FlatBuilder::Finish(Offset root, std::string_view file_identifier) {
    const size_t identifier_size = file_identifier.empty() ? 0 : kFileIdentifierLength;
    PreAlign(sizeof(uint32_t) + identifier_size, min_align_);
    if (identifier_size > 0) {
        PushBytes(file_identifier.data(), kFileIdentifierLength);
    }
    const uint32_t relative = ReferTo(root);
    PushBytes(&relative, sizeof(relative));
}

}  // namespace paimon::nimble
