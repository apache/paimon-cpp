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

#pragma once

#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "paimon/factories/singleton.h"
#include "paimon/result.h"
#include "paimon/status.h"
#include "paimon/visibility.h"

namespace paimon {

class Factory;

/// Store a map from identifier to factory.
/// After registration, you can get the registered factory by calling the `Create()` or `Resolve()`
/// method.
class PAIMON_EXPORT FactoryCreator : public Singleton<FactoryCreator> {
 public:
    /// A factory entry returned by a pluggable on-demand loader.
    /// Each entry carries its own `kind` (for example `"catalog"`, `"filesystem"`, `"format"`,
    /// `"file-index"`, `"global-index"`, `"realtime-index"`, `"credential"`, `"auth"`), allowing
    /// a single provider module to supply factories across multiple kinds without colliding.
    struct ProviderFactory {
        std::string kind;
        std::shared_ptr<Factory> factory;
    };

    using Factories = std::vector<ProviderFactory>;
    using Loader = std::function<Result<Factories>(const std::string&, const std::string&)>;

    FactoryCreator() = default;
    ~FactoryCreator();

    /// Register a factory with the given identifier.
    void Register(const std::string& type, Factory* factory);

    /// Create a factory with the given identifier.
    Factory* Create(const std::string& type) const;

    /// Install an optional process-wide loader for on-demand factory resolution.
    /// A loader returns a complete set of factories from one provider and must keep their
    /// backing module alive until process exit. It is invoked outside the registry mutex and
    /// may call `Create()`, but must not call `Register()` or re-enter `Resolve()`.
    Status InstallLoader(Loader loader);

    /// Resolve a factory by `(kind, id)`.
    /// Checks kind-scoped loaded providers and linked-in factories for backward compatibility,
    /// invoking the installed loader (if any) on a miss. Returns `nullptr` when not found and
    /// no loader is installed.
    Result<Factory*> Resolve(const std::string& kind, const std::string& id);

    /// Get all registered types.
    std::vector<std::string> GetRegisteredType() const;

 private:
    /// @note For test only.
    void TEST_Unregister(const std::string& type);

    /// @note For test only.
    void TEST_ResetLoader();

    std::map<std::string, Factory*> factories_;
    std::map<std::pair<std::string, std::string>, std::shared_ptr<Factory>> providers_;
    Loader loader_;

    mutable std::mutex mutex_;
    std::mutex loading_;
};

}  // namespace paimon
