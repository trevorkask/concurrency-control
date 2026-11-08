//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// nlj_as_hash_join.cpp
//
// Identification: src/optimizer/nlj_as_hash_join.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include <memory>
#include <utility>
#include <vector>

#include "execution/expressions/column_value_expression.h"
#include "execution/expressions/comparison_expression.h"
#include "execution/expressions/logic_expression.h"
#include "execution/plans/hash_join_plan.h"
#include "execution/plans/nested_loop_join_plan.h"
#include "optimizer/optimizer.h"

namespace bustub {
namespace {

auto ExtractJoinKeys(const AbstractExpressionRef &predicate, std::vector<AbstractExpressionRef> *left_keys,
                     std::vector<AbstractExpressionRef> *right_keys) -> bool {
  const auto *logic = dynamic_cast<const LogicExpression *>(predicate.get());
  if (logic != nullptr) {
    return logic->logic_type_ == LogicType::And && ExtractJoinKeys(logic->GetChildAt(0), left_keys, right_keys) &&
           ExtractJoinKeys(logic->GetChildAt(1), left_keys, right_keys);
  }
  const auto *comparison = dynamic_cast<const ComparisonExpression *>(predicate.get());
  if (comparison == nullptr || comparison->comp_type_ != ComparisonType::Equal) {
    return false;
  }
  auto *left = dynamic_cast<const ColumnValueExpression *>(comparison->GetChildAt(0).get());
  auto *right = dynamic_cast<const ColumnValueExpression *>(comparison->GetChildAt(1).get());
  if (left == nullptr || right == nullptr) {
    return false;
  }
  if (left->GetTupleIdx() == 1 && right->GetTupleIdx() == 0) {
    std::swap(left, right);
  }
  if (left->GetTupleIdx() != 0 || right->GetTupleIdx() != 1) {
    return false;
  }
  left_keys->push_back(std::make_shared<ColumnValueExpression>(0, left->GetColIdx(), left->GetReturnType()));
  right_keys->push_back(std::make_shared<ColumnValueExpression>(0, right->GetColIdx(), right->GetReturnType()));
  return true;
}

}

/**
 * @brief optimize nested loop join into hash join.
 * In the starter code, we will check NLJs with exactly one equal condition. You can further support optimizing joins
 * with multiple eq conditions.
 */
auto Optimizer::OptimizeNLJAsHashJoin(const AbstractPlanNodeRef &plan) -> AbstractPlanNodeRef {
  std::vector<AbstractPlanNodeRef> children;
  for (const auto &child : plan->GetChildren()) {
    children.push_back(OptimizeNLJAsHashJoin(child));
  }
  auto optimized = plan->CloneWithChildren(std::move(children));
  const auto *join = dynamic_cast<const NestedLoopJoinPlanNode *>(optimized.get());
  if (join == nullptr || (join->GetJoinType() != JoinType::INNER && join->GetJoinType() != JoinType::LEFT)) {
    return optimized;
  }
  std::vector<AbstractExpressionRef> left_keys;
  std::vector<AbstractExpressionRef> right_keys;
  if (!ExtractJoinKeys(join->Predicate(), &left_keys, &right_keys)) {
    return optimized;
  }
  return std::make_shared<HashJoinPlanNode>(join->output_schema_, join->GetLeftPlan(), join->GetRightPlan(),
                                            std::move(left_keys), std::move(right_keys), join->GetJoinType());
}

}  // namespace bustub
