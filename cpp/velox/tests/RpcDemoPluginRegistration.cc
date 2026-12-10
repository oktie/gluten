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
// with the same result, for positions the RPC operator cannot serve. demo_agg is
// an aggregate function with a varchar intermediate type and companion functions,
// so that an aggregate a library registers can run in partial and final steps.

#include <algorithm>
#include <new>
#include <stdexcept>
#include <string>
#include <vector>

#include "velox/exec/Aggregate.h"
#include "velox/exec/rpc/tests/DemoBatchRPCFunction.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"
#include "velox/functions/Macros.h"
#include "velox/functions/Registerer.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/FlatVector.h"

namespace {

template <typename T>
struct DemoRpcScalarFunction {
  VELOX_DEFINE_FUNCTION_TYPES(T);

  void call(out_type<facebook::velox::Varchar>& result, const arg_type<facebook::velox::Varchar>& prompt) {
    result.append("demo: ");
    result.append(prompt);
  }
};

// demo_agg(varchar) -> varchar: the group's non-NULL values, sorted and joined
// with ','; NULL for a group with none. The intermediate value is the values
// joined with '\n', in any order.
class DemoAggregate final : public facebook::velox::exec::Aggregate {
 public:
  explicit DemoAggregate(facebook::velox::TypePtr resultType) : Aggregate(std::move(resultType)) {}

  int32_t accumulatorFixedWidthSize() const override {
    return sizeof(std::vector<std::string>);
  }

  int32_t accumulatorAlignmentSize() const override {
    return alignof(std::vector<std::string>);
  }

  bool accumulatorUsesExternalMemory() const override {
    return true;
  }

  bool isFixedSize() const override {
    return false;
  }

  void addRawInput(
      char** groups,
      const facebook::velox::SelectivityVector& rows,
      const std::vector<facebook::velox::VectorPtr>& args,
      bool /*mayPushdown*/) override {
    facebook::velox::DecodedVector decoded(*args[0], rows);
    rows.applyToSelected([&](auto row) {
      if (!decoded.isNullAt(row)) {
        add(groups[row], decoded.valueAt<facebook::velox::StringView>(row).str());
      }
    });
  }

  void addSingleGroupRawInput(
      char* group,
      const facebook::velox::SelectivityVector& rows,
      const std::vector<facebook::velox::VectorPtr>& args,
      bool mayPushdown) override {
    std::vector<char*> groups(rows.end(), group);
    addRawInput(groups.data(), rows, args, mayPushdown);
  }

  void addIntermediateResults(
      char** groups,
      const facebook::velox::SelectivityVector& rows,
      const std::vector<facebook::velox::VectorPtr>& args,
      bool /*mayPushdown*/) override {
    facebook::velox::DecodedVector decoded(*args[0], rows);
    rows.applyToSelected([&](auto row) {
      if (decoded.isNullAt(row)) {
        return;
      }
      const auto text = decoded.valueAt<facebook::velox::StringView>(row).str();
      size_t begin = 0;
      while (true) {
        const auto end = text.find('\n', begin);
        add(groups[row], text.substr(begin, end - begin));
        if (end == std::string::npos) {
          break;
        }
        begin = end + 1;
      }
    });
  }

  void addSingleGroupIntermediateResults(
      char* group,
      const facebook::velox::SelectivityVector& rows,
      const std::vector<facebook::velox::VectorPtr>& args,
      bool mayPushdown) override {
    std::vector<char*> groups(rows.end(), group);
    addIntermediateResults(groups.data(), rows, args, mayPushdown);
  }

  void extractAccumulators(char** groups, int32_t numGroups, facebook::velox::VectorPtr* result) override {
    extract(groups, numGroups, result, /*sorted=*/false, '\n');
  }

  void extractValues(char** groups, int32_t numGroups, facebook::velox::VectorPtr* result) override {
    extract(groups, numGroups, result, /*sorted=*/true, ',');
  }

 protected:
  void initializeNewGroupsInternal(char** groups, folly::Range<const facebook::velox::vector_size_t*> indices)
      override {
    for (const auto index : indices) {
      new (groups[index] + offset_) std::vector<std::string>();
      setNull(groups[index]);
    }
  }

  void destroyInternal(folly::Range<char**> groups) override {
    for (auto* group : groups) {
      valuesOf(group)->~vector();
    }
  }

 private:
  std::vector<std::string>* valuesOf(char* group) const {
    return reinterpret_cast<std::vector<std::string>*>(group + offset_);
  }

  void add(char* group, std::string value) {
    valuesOf(group)->push_back(std::move(value));
    clearNull(group);
  }

  void extract(char** groups, int32_t numGroups, facebook::velox::VectorPtr* result, bool sorted, char separator) {
    auto* flat = (*result)->asFlatVector<facebook::velox::StringView>();
    flat->resize(numGroups);
    for (int32_t i = 0; i < numGroups; ++i) {
      if (isNull(groups[i])) {
        flat->setNull(i, true);
        continue;
      }
      auto values = *valuesOf(groups[i]);
      if (sorted) {
        std::sort(values.begin(), values.end());
      }
      std::string joined;
      for (const auto& value : values) {
        joined += (joined.empty() ? "" : std::string(1, separator)) + value;
      }
      flat->set(i, facebook::velox::StringView(joined));
    }
  }
};

void registerDemoAggregate() {
  using namespace facebook::velox;
  exec::registerAggregateFunction(
      "demo_agg",
      {exec::AggregateFunctionSignatureBuilder()
           .returnType("varchar")
           .intermediateType("varchar")
           .argumentType("varchar")
           .build()},
      [](core::AggregationNode::Step, const std::vector<TypePtr>&, const TypePtr& resultType, const core::QueryConfig&)
          -> std::unique_ptr<exec::Aggregate> { return std::make_unique<DemoAggregate>(resultType); },
      /*registerCompanionFunctions=*/true,
      /*overwrite=*/false);
}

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
  using facebook::velox::exec::rpc::DemoBatchRPCFunction;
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
  registerDemoAggregate();
}
}
