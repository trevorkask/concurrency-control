//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// nested_index_join_executor.cpp
//
// Identification: src/execution/nested_index_join_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/nested_index_join_executor.h"
#include <utility>

#include "type/value_factory.h"

namespace bustub {

/**
 * Creates a new nested index join executor.
 * @param exec_ctx the context that the nested index join should be performed in
 * @param plan the nested index join plan to be executed
 * @param child_executor the outer table
 */
NestedIndexJoinExecutor::NestedIndexJoinExecutor(ExecutorContext *exec_ctx, const NestedIndexJoinPlanNode *plan,
                                                 std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx), plan_(plan), left_executor_(std::move(child_executor)) {
  if (plan->GetJoinType() != JoinType::LEFT && plan->GetJoinType() != JoinType::INNER) {
    // Note for Spring 2025: You ONLY need to implement left join and inner join.
    throw bustub::NotImplementedException(fmt::format("join type {} not supported", plan->GetJoinType()));
  }
}

void NestedIndexJoinExecutor::Init() {
  left_executor_->Init();
  left_tuples_.clear();
  left_rids_.clear();
  left_offset_ = 0;
  right_offset_ = 0;
  right_ready_ = false;
  matched_ = false;
  finished_ = false;
  table_info_ = exec_ctx_->GetCatalog()->GetTable(plan_->GetInnerTableOid());
  index_info_ = exec_ctx_->GetCatalog()->GetIndex(plan_->GetIndexOid());
  matches_.clear();
}

auto NestedIndexJoinExecutor::MakeJoinedTuple(const Tuple *right) const -> Tuple {
  const auto &left_schema = left_executor_->GetOutputSchema();
  const auto &right_schema = plan_->InnerTableSchema();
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

auto NestedIndexJoinExecutor::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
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
      matches_.clear();
      auto key = plan_->KeyPredicate()->Evaluate(&left_tuples_[left_offset_], left_executor_->GetOutputSchema());
      if (!key.IsNull()) {
        Tuple key_tuple({key.CastAs(index_info_->key_schema_.GetColumn(0).GetType())}, &index_info_->key_schema_);
        index_info_->index_->ScanKey(key_tuple, &matches_, exec_ctx_->GetTransaction());
      }
    }
    if (right_offset_ == matches_.size()) {
      if (!matched_ && plan_->GetJoinType() == JoinType::LEFT) {
        tuple_batch->push_back(MakeJoinedTuple(nullptr));
        rid_batch->emplace_back();
      }
      ++left_offset_;
      right_ready_ = false;
      continue;
    }
    auto [meta, right] = table_info_->table_->GetTuple(matches_[right_offset_++]);
    if (!meta.is_deleted_) {
      matched_ = true;
      tuple_batch->push_back(MakeJoinedTuple(&right));
      rid_batch->emplace_back();
    }
  }
  return !tuple_batch->empty();
}

}  // namespace bustub
