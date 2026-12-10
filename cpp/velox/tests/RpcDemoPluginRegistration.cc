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

// Entry point of rpc_demo_plugin. demo_rpc registers itself from a static
// initializer (DemoRPCFunctionRegistration.cpp); the others are registered
// here, so the plugin covers both registration styles a loader must support.
// demo_failing_batch_rpc fails its query from plugin code, so a test can check
// that the error crosses into libvelox.so. demo_rpc is also a scalar function
// with the same result, for positions the RPC operator cannot serve.
// demo_slow_rpc is demo_rpc answering after 30 s, so a test can cancel a query
// while its calls are outstanding.

#include <condition_variable>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <folly/futures/Promise.h>

#include "velox/exec/rpc/tests/DemoBatchRPCFunction.h"
#include "velox/exec/rpc/tests/DemoRPCFunction.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"
#include "velox/functions/Macros.h"
#include "velox/functions/Registerer.h"

namespace {

template <typename T>
struct DemoRpcScalarFunction {
  VELOX_DEFINE_FUNCTION_TYPES(T);

  void call(out_type<facebook::velox::Varchar>& result, const arg_type<facebook::velox::Varchar>& prompt) {
    result.append("demo: ");
    result.append(prompt);
  }
};

// Answers every row "demo: <arg>" after 30 s, or with an error as soon as the operator closes the
// function (a cancelled query). Its own promises are always fulfilled, never broken: a broken
// promise's exception would be freed by another library's copy of the C++ runtime.
class DemoSlowRPCFunction final : public facebook::velox::exec::rpc::DemoAsyncRPCFunction {
 public:
  using RPCResponse = facebook::velox::exec::rpc::RPCResponse;

  ~DemoSlowRPCFunction() override {
    close();
  }

  // Called by the operator when it closes, which may be long before the last reference to the
  // function goes away. Safe to call more than once.
  void close() noexcept override {
    std::vector<std::pair<std::string, folly::Promise<RPCResponse>>> pending;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      closed_ = true;
    }
    wakeup_.notify_all();
    if (answerer_.joinable()) {
      answerer_.join();
    }
    {
      std::lock_guard<std::mutex> lock(mutex_);
      pending.swap(pending_);
    }
    for (auto& entry : pending) {
      RPCResponse response;
      response.setError(facebook::velox::rpc::RPCErrorKind::kTimeout, "cancelled");
      entry.second.setValue(std::move(response));
    }
  }

  std::string name() const override {
    return "demo_slow_rpc";
  }

  std::vector<std::pair<facebook::velox::vector_size_t, folly::SemiFuture<RPCResponse>>> dispatchPerRow(
      const facebook::velox::SelectivityVector& rows,
      const std::vector<facebook::velox::VectorPtr>& args) override {
    std::vector<std::pair<facebook::velox::vector_size_t, folly::SemiFuture<RPCResponse>>> results;
    auto* prompts = args[0]->as<facebook::velox::SimpleVector<facebook::velox::StringView>>();
    std::lock_guard<std::mutex> lock(mutex_);
    rows.applyToSelected([&](facebook::velox::vector_size_t row) {
      folly::Promise<RPCResponse> promise;
      results.emplace_back(row, promise.getSemiFuture());
      pending_.emplace_back(prompts->valueAt(row).str(), std::move(promise));
    });
    if (!answerer_.joinable()) {
      answerer_ = std::thread([this] { answerLater(); });
    }
    return results;
  }

 private:
  void answerLater() {
    std::unique_lock<std::mutex> lock(mutex_);
    if (wakeup_.wait_for(lock, std::chrono::seconds(30), [this] { return closed_; })) {
      return;
    }
    for (auto& pending : pending_) {
      RPCResponse response;
      response.setPayload(facebook::velox::exec::rpc::makeTextPayload("demo: " + pending.first));
      pending.second.setValue(std::move(response));
    }
    pending_.clear();
  }

  std::mutex mutex_;
  std::condition_variable wakeup_;
  bool closed_{false};
  std::vector<std::pair<std::string, folly::Promise<RPCResponse>>> pending_;
  std::thread answerer_;
};

} // namespace

extern "C" {

void registerExtensions() {
  // This library links its own copy of the unwinder (-static-libgcc). An exception that unwinds
  // through its frames before it has thrown once aborts the process in _Unwind_SetGR, for example
  // the default AsyncRPCFunction::accumulateBatch() rejecting BATCH mode for demo_rpc. One throw and
  // catch here initializes it.
  try {
    throw std::runtime_error("init unwinder");
  } catch (const std::exception&) {
  }
  using facebook::velox::exec::rpc::AsyncRPCFunctionRegistry;
  using facebook::velox::exec::rpc::DemoAsyncRPCFunction;
  using facebook::velox::exec::rpc::DemoBatchRPCFunction;
  AsyncRPCFunctionRegistry::registerFunction(
      "demo_slow_rpc", []() { return std::make_shared<DemoSlowRPCFunction>(); }, DemoAsyncRPCFunction::signatures());
  AsyncRPCFunctionRegistry::registerFunction(
      "demo_batch_rpc", []() { return std::make_shared<DemoBatchRPCFunction>(); }, DemoBatchRPCFunction::signatures());
  AsyncRPCFunctionRegistry::registerFunction(
      "demo_failing_batch_rpc",
      []() {
        return std::make_shared<DemoBatchRPCFunction>(
            DemoBatchRPCFunction::ResponseOrder::kInOrder,
            std::unordered_set<int32_t>{0},
            /*failWholeBatch=*/false,
            /*failOnError=*/true);
      },
      DemoBatchRPCFunction::signatures());
  facebook::velox::registerFunction<DemoRpcScalarFunction, facebook::velox::Varchar, facebook::velox::Varchar>(
      {"demo_rpc"});
}
}
