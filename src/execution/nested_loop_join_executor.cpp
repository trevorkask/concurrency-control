//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// nested_loop_join_executor.cpp
//
// Identification: src/execution/nested_loop_join_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/nested_loop_join_executor.h"
#include <utility>
#include "binder/table_ref/bound_join_ref.h"
#include "common/exception.h"

#include "type/value_factory.h"

namespace bustub {

/**
 * Construct a new NestedLoopJoinExecutor instance.
 * @param exec_ctx The executor context
 * @param plan The nested loop join plan to be executed
 * @param left_executor The child executor that produces tuple for the left side of join
 * @param right_executor The child executor that produces tuple for the right side of join
 */
NestedLoopJoinExecutor::NestedLoopJoinExecutor(ExecutorContext *exec_ctx, const NestedLoopJoinPlanNode *plan,
                                               std::unique_ptr<AbstractExecutor> &&left_executor,
                                               std::unique_ptr<AbstractExecutor> &&right_executor)
    : AbstractExecutor(exec_ctx),
      plan_(plan),
      left_executor_(std::move(left_executor)),
      right_executor_(std::move(right_executor)) {
  if (plan->GetJoinType() != JoinType::LEFT && plan->GetJoinType() != JoinType::INNER) {
    // Note for Spring 2025: You ONLY need to implement left join and inner join.
    throw bustub::NotImplementedException(fmt::format("join type {} not supported", plan->GetJoinType()));
  }
}

/** Initialize the join */
void NestedLoopJoinExecutor::Init() {
  left_executor_->Init();
  left_tuples_.clear();
  left_rids_.clear();
  left_offset_ = 0;
  right_offset_ = 0;
  right_ready_ = false;
  matched_ = false;
  finished_ = false;
  right_tuples_.clear();
  right_rids_.clear();
}

auto NestedLoopJoinExecutor::MakeJoinedTuple(const Tuple *right) const -> Tuple {
  const auto &left_schema = left_executor_->GetOutputSchema();
  const auto &right_schema = right_executor_->GetOutputSchema();
  std::vector<Value> values;
  values.reserve(GetOutputSchema().GetColumnCount());
  for (uint32_t i = 0; i < left_schema.GetColumnCount(); ++i) {
    values.push_back(left_tuples_[left_offset_].GetValue(&left_schema, i));
  }
  for (uint32_t i = 0; i < right_schema.GetColumnCount(); ++i) {
    values.push_back(right == nullptr ? ValueFactory::GetNullValueByType(right_schema.GetColumn(i).GetType())
                                      : right->GetValue(&right_schema, i));
  }
  return Tuple(values, &GetOutputSchema());
}

/**
 * Yield the next tuple batch from the join.
 * @param[out] tuple_batch The next tuple batch produced by the join
 * @param[out] rid_batch The next tuple RID batch produced by the join
 * @param batch_size The number of tuples to be included in the batch (default: BUSTUB_BATCH_SIZE)
 * @return `true` if a tuple was produced, `false` if there are no more tuples
 */
auto NestedLoopJoinExecutor::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
                                  size_t batch_size) -> bool {
  tuple_batch->clear();
  rid_batch->clear();
  while (tuple_batch->size() < batch_size && !finished_) {
    if (left_offset_ == left_tuples_.size()) {
      if (!left_executor_->Next(&left_tuples_, &left_rids_, BUSTUB_BATCH_SIZE)) {
        finished_ = true;
        break;
      }
      left_offset_ = 0;
    }
    if (!right_ready_) {
      right_offset_ = 0;
      matched_ = false;
      right_ready_ = true;
      right_executor_->Init();
      right_tuples_.clear();
      right_rids_.clear();
    }
    if (right_offset_ == right_tuples_.size()) {
      if (!right_executor_->Next(&right_tuples_, &right_rids_, BUSTUB_BATCH_SIZE)) {
        if (!matched_ && plan_->GetJoinType() == JoinType::LEFT) {
          tuple_batch->push_back(MakeJoinedTuple(nullptr));
          rid_batch->emplace_back();
        }
        ++left_offset_;
        right_ready_ = false;
        continue;
      }
      right_offset_ = 0;
    }
    const auto &right = right_tuples_[right_offset_++];
    auto result = plan_->Predicate()->EvaluateJoin(&left_tuples_[left_offset_], left_executor_->GetOutputSchema(),
                                                   &right, right_executor_->GetOutputSchema());
    if (!result.IsNull() && result.GetAs<bool>()) {
      matched_ = true;
      tuple_batch->push_back(MakeJoinedTuple(&right));
      rid_batch->emplace_back();
    }
  }
  return !tuple_batch->empty();
}

}  // namespace bustub
