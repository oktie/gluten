/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "rpc/RpcLibraryLoader.h"

#include <dlfcn.h>
#include <folly/ScopeGuard.h>
#include <glog/logging.h>

#include <algorithm>
#include <unordered_set>

#include "utils/Exception.h"
#include "utils/StringUtil.h"
#include "velox/exec/Aggregate.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"

namespace gluten {

namespace {

const char* const kRegisterExtensions = "registerExtensions";

std::string dlerrorText() {
  const char* error = dlerror();
  return error != nullptr ? error : "unknown error";
}

// The names in Velox's aggregate function registry that are not companion
// functions (_partial, _merge, _extract, _merge_extract).
std::unordered_set<std::string> registeredAggregateFunctions() {
  std::unordered_set<std::string> names;
  facebook::velox::exec::aggregateFunctions().withRLock([&](const auto& functions) {
    for (const auto& [name, entry] : functions) {
      if (!entry.metadata.companionFunction) {
        names.insert(name);
      }
    }
  });
  return names;
}

} // namespace

RpcLibraryLoader& RpcLibraryLoader::instance() {
  static RpcLibraryLoader loader;
  return loader;
}

std::vector<std::string> RpcLibraryLoader::load(const std::string& commaSeparatedPaths) {
  using facebook::velox::exec::rpc::AsyncRPCFunctionRegistry;
  std::lock_guard<std::mutex> lock(mutex_);
  const auto before = AsyncRPCFunctionRegistry::registeredFunctions();
  const auto aggregatesBefore = registeredAggregateFunctions();
  // Recorded however the loads end: a library that failed may have registered some first.
  SCOPE_EXIT {
    for (const auto& name : registeredAggregateFunctions()) {
      if (aggregatesBefore.count(name) == 0 && aggregateFunctionNames_.insert(name).second) {
        LOG(INFO) << "Registered aggregate function from an RPC library: " << name;
      }
    }
  };
  for (const auto& path : splitPaths(commaSeparatedPaths)) {
    loadLibrary(path);
  }
  std::vector<std::string> added;
  for (const auto& name : AsyncRPCFunctionRegistry::registeredFunctions()) {
    if (before.count(name) == 0) {
      added.push_back(name);
    }
  }
  std::sort(added.begin(), added.end());
  if (!added.empty()) {
    std::string names;
    for (const auto& name : added) {
      names += (names.empty() ? "" : ", ") + name;
    }
    LOG(INFO) << "Registered " << added.size() << " RPC functions: " << names;
  }
  return added;
}

std::vector<std::string> RpcLibraryLoader::aggregateFunctionNames() {
  std::lock_guard<std::mutex> lock(mutex_);
  return {aggregateFunctionNames_.begin(), aggregateFunctionNames_.end()};
}

void RpcLibraryLoader::loadLibrary(const std::string& path) {
  if (auto it = failures_.find(path); it != failures_.end()) {
    throw GlutenException(it->second);
  }
  if (handles_.count(path) > 0) {
    LOG(INFO) << "RPC library already loaded: " << path;
    return;
  }
  dlerror();
  void* handle = dlopen(path.c_str(), RTLD_NOW | RTLD_GLOBAL);
  if (handle == nullptr) {
    throw GlutenException("Failed to load RPC library " + path + ": " + dlerrorText());
  }
  // The same file under another path: dlopen returned the existing handle,
  // and the path shares its outcome.
  for (const auto& [loadedPath, loadedHandle] : handles_) {
    if (loadedHandle == handle) {
      handles_.emplace(path, handle);
      if (auto it = failures_.find(loadedPath); it != failures_.end()) {
        failures_.emplace(path, it->second);
        throw GlutenException(it->second);
      }
      LOG(INFO) << "RPC library " << path << " is already loaded as " << loadedPath;
      return;
    }
  }
  handles_.emplace(path, handle);
  dlerror();
  auto* registerExtensions = reinterpret_cast<void (*)()>(dlsym(handle, kRegisterExtensions));
  // dlsym() also searches the library's dependencies: a library without a
  // registerExtensions() of its own finds the one of a library it depends on,
  // which must not run twice. The library takes that call's outcome instead.
  if (registerExtensions != nullptr) {
    if (auto it = calledHooks_.find(registerExtensions); it != calledHooks_.end()) {
      LOG(INFO) << "RPC library " << path << " has no registerExtensions() of its own";
      if (it->second.has_value()) {
        failures_.emplace(path, "Failed to register RPC library " + path + ": " + *it->second);
        throw GlutenException(failures_.at(path));
      }
      registerExtensions = nullptr;
    }
  }
  if (registerExtensions != nullptr) {
    std::optional<std::string> error;
    try {
      registerExtensions();
    } catch (const std::exception& e) {
      error = e.what();
    } catch (...) {
      error = "unknown error";
    }
    calledHooks_.emplace(registerExtensions, error);
    if (error.has_value()) {
      failures_.emplace(path, "Failed to register RPC library " + path + ": " + *error);
      throw GlutenException(failures_.at(path));
    }
  }
  LOG(INFO) << "Loaded RPC library: " << path << (registerExtensions != nullptr ? "" : " (no registerExtensions)");
}

} // namespace gluten
