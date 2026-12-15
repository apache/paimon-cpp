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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "paimon/factories/factory_creator.h"

#include <cstdlib>
#include <iostream>
#include <set>
#include <utility>

#include "paimon/factories/factory.h"

namespace paimon {

FactoryCreator::~FactoryCreator() {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto iter : factories_) {
        delete iter.second;
        iter.second = nullptr;
    }
}

Factory* FactoryCreator::Create(const std::string& type) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto iter = factories_.find(type);
    if (iter == factories_.end()) {
        return nullptr;
    }
    return iter->second;
}

Status FactoryCreator::InstallLoader(Loader loader) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!loader || loader_) {
        return Status::Invalid("expected one non-empty factory loader");
    }
    loader_ = std::move(loader);
    return Status::OK();
}

Result<Factory*> FactoryCreator::Resolve(const std::string& kind, const std::string& id) {
    const auto key = std::make_pair(kind, id);
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto provider_iter = providers_.find(key);
        if (provider_iter != providers_.end()) {
            return provider_iter->second.get();
        }
        auto linked = factories_.find(id);
        if (linked != factories_.end()) {
            return linked->second;
        }
        if (!loader_) {
            return static_cast<Factory*>(nullptr);
        }
    }

    // Invoke the loader outside the registry mutex and reject re-entry on the same thread
    // to prevent cycles between constructors or nested factory lookups.
    static thread_local bool in_loader = false;
    if (in_loader) {
        return Status::Invalid("recursive factory load");
    }

    std::lock_guard<std::mutex> load_lock(loading_);
    Loader loader;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto provider_iter = providers_.find(key);
        if (provider_iter != providers_.end()) {
            return provider_iter->second.get();
        }
        auto linked = factories_.find(id);
        if (linked != factories_.end()) {
            return linked->second;
        }
        if (!loader_) {
            return static_cast<Factory*>(nullptr);
        }
        loader = loader_;
    }

    struct LoadingGuard {
        LoadingGuard() {
            in_loader = true;
        }
        ~LoadingGuard() {
            in_loader = false;
        }
    } guard;

    PAIMON_ASSIGN_OR_RAISE(Factories factories, loader(kind, id));
    decltype(providers_) staged;
    for (const auto& entry : factories) {
        if (entry.kind.empty() || !entry.factory || !entry.factory->Identifier() ||
            !*entry.factory->Identifier() ||
            !staged.emplace(std::make_pair(entry.kind, entry.factory->Identifier()), entry.factory)
                 .second) {
            return Status::Invalid("invalid or duplicate provider factory");
        }
    }
    if (staged.find(key) == staged.end()) {
        return Status::Invalid("provider did not supply the requested factory");
    }

    std::lock_guard<std::mutex> lock(mutex_);
    for (const auto& item : staged) {
        if (factories_.count(item.first.second) > 0 || providers_.count(item.first) > 0) {
            return Status::Invalid("provider conflicts with a registered factory");
        }
    }
    providers_.merge(staged);
    return providers_.at(key).get();
}

void FactoryCreator::Register(const std::string& type, Factory* factory) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto iter = factories_.find(type);
    if (iter != factories_.end()) {
        std::cerr << "register conflict: type " << type << " already exist" << std::endl;
        std::abort();
    }
    factories_[type] = factory;
}

void FactoryCreator::TEST_Unregister(const std::string& type) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto iter = factories_.find(type);
    if (iter != factories_.end()) {
        delete iter->second;
        factories_.erase(iter);
    }
}

void FactoryCreator::TEST_ResetLoader() {
    std::lock_guard<std::mutex> load_lock(loading_);
    std::lock_guard<std::mutex> lock(mutex_);
    loader_ = nullptr;
    providers_.clear();
}

std::vector<std::string> FactoryCreator::GetRegisteredType() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::set<std::string> types;
    for (const auto& kv : factories_) {
        types.insert(kv.first);
    }
    for (const auto& kv : providers_) {
        types.insert(kv.first.second);
    }
    return {types.begin(), types.end()};
}

}  // namespace paimon
