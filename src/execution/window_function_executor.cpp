//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// window_function_executor.cpp
//
// Identification: src/execution/window_function_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/window_function_executor.h"

#include <algorithm>
#include <unordered_map>
#include <utility>

#include "execution/execution_common.h"
#include "execution/plans/aggregation_plan.h"
#include "execution/plans/window_plan.h"
#include "storage/table/tuple.h"
#include "type/value_factory.h"

namespace bustub {

/**
 * Construct a new WindowFunctionExecutor instance.
 * @param exec_ctx The executor context
 * @param plan The window aggregation plan to be executed
 */
WindowFunctionExecutor::WindowFunctionExecutor(ExecutorContext *exec_ctx, const WindowFunctionPlanNode *plan,
                                               std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx), plan_(plan), child_executor_(std::move(child_executor)) {}

/** Initialize the window aggregation */
void WindowFunctionExecutor::Init() {
  results_.clear();
  next_result_ = 0;
  child_executor_->Init();
  const auto &schema = child_executor_->GetOutputSchema();
  std::vector<OrderBy> order_bys;
  if (!plan_->window_functions_.empty()) {
    order_bys = plan_->window_functions_.begin()->second.order_by_;
  }
  TupleComparator comparator(order_bys);
  std::vector<SortEntry> rows;
  std::vector<Tuple> tuples;
  std::vector<RID> rids;
  while (child_executor_->Next(&tuples, &rids, BUSTUB_BATCH_SIZE)) {
    for (auto &tuple : tuples) {
      auto key = GenerateSortKey(tuple, order_bys, schema);
      rows.emplace_back(std::move(key), std::move(tuple));
    }
  }
  if (!order_bys.empty()) {
    std::stable_sort(rows.begin(), rows.end(), comparator);
  }

  std::vector<std::vector<Value>> values(rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    for (uint32_t column = 0; column < plan_->columns_.size(); ++column) {
      if (plan_->window_functions_.count(column) != 0) {
        values[i].push_back(ValueFactory::GetNullValueByType(GetOutputSchema().GetColumn(column).GetType()));
      } else {
        values[i].push_back(plan_->columns_[column]->Evaluate(&rows[i].second, schema));
      }
    }
  }

  for (const auto &[column, window] : plan_->window_functions_) {
    std::unordered_map<AggregateKey, std::vector<size_t>> partitions;
    for (size_t i = 0; i < rows.size(); ++i) {
      AggregateKey key;
      for (const auto &expression : window.partition_by_) {
        key.group_bys_.push_back(expression->Evaluate(&rows[i].second, schema));
      }
      partitions[std::move(key)].push_back(i);
    }
    for (const auto &[key, partition] : partitions) {
      auto result = ValueFactory::GetNullValueByType(GetOutputSchema().GetColumn(column).GetType());
      if (window.type_ == WindowFunctionType::CountStarAggregate ||
          window.type_ == WindowFunctionType::CountAggregate) {
        result = ValueFactory::GetIntegerValue(0);
      }
      for (size_t i = 0; i < partition.size(); ++i) {
        const auto row = partition[i];
        if (window.type_ == WindowFunctionType::Rank) {
          if (i == 0 || comparator(rows[partition[i - 1]], rows[row])) {
            result = ValueFactory::GetIntegerValue(static_cast<int32_t>(i + 1));
          }
        } else if (window.type_ == WindowFunctionType::CountStarAggregate) {
          result = result.Add(ValueFactory::GetIntegerValue(1));
        } else {
          auto incoming = window.function_->Evaluate(&rows[row].second, schema);
          if (!incoming.IsNull()) {
            switch (window.type_) {
              case WindowFunctionType::CountAggregate:
                result = result.Add(ValueFactory::GetIntegerValue(1));
                break;
              case WindowFunctionType::SumAggregate:
                result = result.IsNull() ? incoming : result.Add(incoming);
                break;
              case WindowFunctionType::MinAggregate:
                if (result.IsNull() || incoming.CompareLessThan(result) == CmpBool::CmpTrue) {
                  result = incoming;
                }
                break;
              case WindowFunctionType::MaxAggregate:
                if (result.IsNull() || incoming.CompareGreaterThan(result) == CmpBool::CmpTrue) {
                  result = incoming;
                }
                break;
              default:
                break;
            }
          }
        }
        if (!window.order_by_.empty()) {
          values[row][column] = result;
        }
      }
      if (window.order_by_.empty()) {
        for (auto row : partition) {
          values[row][column] = result;
        }
      }
    }
  }
  results_.reserve(rows.size());
  for (const auto &row : values) {
    results_.emplace_back(row, &GetOutputSchema());
  }
}

/**
 * Yield the next tuple batch from the window aggregation.
 * @param[out] tuple_batch The next tuple batch produced by the window aggregation
 * @param[out] rid_batch The next tuple RID batch produced by the window aggregation
 * @param batch_size The number of tuples to be included in the batch (default: BUSTUB_BATCH_SIZE)
 * @return `true` if a tuple was produced, `false` if there are no more tuples
 */
auto WindowFunctionExecutor::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
                                  size_t batch_size) -> bool {
  tuple_batch->clear();
  rid_batch->clear();
  while (tuple_batch->size() < batch_size && next_result_ < results_.size()) {
    tuple_batch->push_back(results_[next_result_++]);
    rid_batch->emplace_back();
  }
  return !tuple_batch->empty();
}
}  // namespace bustub
