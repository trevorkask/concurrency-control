//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// seqscan_as_indexscan.cpp
//
// Identification: src/optimizer/seqscan_as_indexscan.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include <algorithm>
#include <memory>
#include <unordered_map>
#include <utility>
#include <vector>

#include "execution/expressions/column_value_expression.h"
#include "execution/expressions/comparison_expression.h"
#include "execution/expressions/constant_value_expression.h"
#include "execution/expressions/logic_expression.h"
#include "execution/plans/index_scan_plan.h"
#include "execution/plans/seq_scan_plan.h"
#include "optimizer/optimizer.h"

namespace bustub {
namespace {

using EqualityMap = std::unordered_map<uint32_t, AbstractExpressionRef>;

auto CollectEqualities(const AbstractExpressionRef &expression) -> std::vector<EqualityMap> {
  const auto *logic = dynamic_cast<const LogicExpression *>(expression.get());
  if (logic != nullptr) {
    auto left = CollectEqualities(logic->GetChildAt(0));
    auto right = CollectEqualities(logic->GetChildAt(1));
    if (logic->logic_type_ == LogicType::Or) {
      if (left.size() + right.size() > 256) {
        return {{}};
      }
      left.insert(left.end(), right.begin(), right.end());
      return left;
    }
    if (left.size() * right.size() > 256) {
      return {{}};
    }
    std::vector<EqualityMap> result;
    for (const auto &lhs : left) {
      for (const auto &rhs : right) {
        auto combined = lhs;
        combined.insert(rhs.begin(), rhs.end());
        result.push_back(std::move(combined));
      }
    }
    return result;
  }
  const auto *comparison = dynamic_cast<const ComparisonExpression *>(expression.get());
  if (comparison != nullptr && comparison->comp_type_ == ComparisonType::Equal) {
    for (size_t i = 0; i < 2; ++i) {
      const auto *column = dynamic_cast<const ColumnValueExpression *>(comparison->GetChildAt(i).get());
      auto constant = comparison->GetChildAt(1 - i);
      if (column != nullptr && column->GetTupleIdx() == 0 &&
          dynamic_cast<const ConstantValueExpression *>(constant.get()) != nullptr) {
        return {{{column->GetColIdx(), constant}}};
      }
    }
  }
  return {{}};
}

}

/**
 * @brief Optimizes seq scan as index scan if there's an index on a table
 */
auto Optimizer::OptimizeSeqScanAsIndexScan(const bustub::AbstractPlanNodeRef &plan) -> AbstractPlanNodeRef {
  std::vector<AbstractPlanNodeRef> children;
  for (const auto &child : plan->GetChildren()) {
    children.push_back(OptimizeSeqScanAsIndexScan(child));
  }
  auto optimized = plan->CloneWithChildren(std::move(children));
  const auto *scan = dynamic_cast<const SeqScanPlanNode *>(optimized.get());
  if (scan == nullptr || scan->filter_predicate_ == nullptr) {
    return optimized;
  }
  auto alternatives = CollectEqualities(scan->filter_predicate_);
  auto table = catalog_.GetTable(scan->GetTableOid());
  std::shared_ptr<IndexScanPlanNode> best_plan;
  size_t best_prefix = 0;
  for (const auto &index : catalog_.GetTableIndexes(table->name_)) {
    if (index->index_type_ != IndexType::BPlusTreeIndex) {
      continue;
    }
    const auto &columns = index->index_->GetKeyAttrs();
    size_t matching_prefix = columns.size();
    std::vector<std::vector<AbstractExpressionRef>> keys;
    for (const auto &equalities : alternatives) {
      std::vector<AbstractExpressionRef> prefix;
      for (auto column : columns) {
        auto it = equalities.find(column);
        if (it == equalities.end()) {
          break;
        }
        prefix.push_back(it->second);
      }
      matching_prefix = std::min(matching_prefix, prefix.size());
      keys.push_back(std::move(prefix));
    }
    if (matching_prefix > best_prefix) {
      best_prefix = matching_prefix;
      best_plan = std::make_shared<IndexScanPlanNode>(scan->output_schema_, table->oid_, index->index_oid_,
                                                      scan->filter_predicate_);
      best_plan->lookup_keys_ = std::move(keys);
    }
  }
  if (best_plan != nullptr) {
    return best_plan;
  }
  return optimized;
}

}  // namespace bustub
