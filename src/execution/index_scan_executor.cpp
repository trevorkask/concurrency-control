//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// index_scan_executor.cpp
//
// Identification: src/execution/index_scan_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/index_scan_executor.h"
#include <algorithm>
#include <unordered_set>
#include <utility>

#include "common/exception.h"
#include "concurrency/transaction_manager.h"
#include "execution/execution_common.h"
#include "storage/index/b_plus_tree_index.h"
#include "type/type.h"

namespace bustub {

/**
 * Creates a new index scan executor.
 * @param exec_ctx the executor context
 * @param plan the index scan plan to be executed
 */
IndexScanExecutor::IndexScanExecutor(ExecutorContext *exec_ctx, const IndexScanPlanNode *plan)
    : AbstractExecutor(exec_ctx), plan_(plan) {}

template <size_t KeySize>
void IndexScanExecutor::CollectRids() {
  auto *index =
      dynamic_cast<BPlusTreeIndex<GenericKey<KeySize>, RID, GenericComparator<KeySize>> *>(index_info_->index_.get());
  if (index == nullptr) {
    throw ExecutionException("Index scan requires a B+ tree index");
  }
  auto keys = plan_->lookup_keys_;
  if (keys.empty() && !plan_->pred_keys_.empty()) {
    if (index_info_->key_schema_.GetColumnCount() == 1) {
      for (const auto &key : plan_->pred_keys_) {
        keys.push_back({key});
      }
    } else {
      keys.push_back(plan_->pred_keys_);
    }
  }
  if (keys.empty()) {
    for (auto iterator = index->GetBeginIterator(); !iterator.IsEnd(); ++iterator) {
      rids_.push_back((*iterator).second);
    }
    return;
  }

  auto &schema = index_info_->key_schema_;
  for (const auto &prefix : keys) {
    std::vector<Value> values;
    bool has_null = false;
    for (size_t i = 0; i < prefix.size(); ++i) {
      auto value = prefix[i]->Evaluate(nullptr, schema);
      has_null = has_null || value.IsNull();
      values.push_back(value.CastAs(schema.GetColumn(i).GetType()));
    }
    if (has_null) {
      continue;
    }
    if (values.size() == schema.GetColumnCount()) {
      index->ScanKey(Tuple(values, &schema), &rids_, exec_ctx_->GetTransaction());
      continue;
    }
    for (size_t i = values.size(); i < schema.GetColumnCount(); ++i) {
      values.push_back(Type::GetMinValue(schema.GetColumn(i).GetType()));
    }
    GenericKey<KeySize> lower_bound;
    lower_bound.SetFromKey(Tuple(values, &schema));
    for (auto iterator = index->GetBeginIterator(lower_bound); !iterator.IsEnd(); ++iterator) {
      auto [key, rid] = *iterator;
      bool matches = true;
      for (size_t i = 0; i < prefix.size(); ++i) {
        if (key.ToValue(&schema, i).CompareEquals(values[i]) != CmpBool::CmpTrue) {
          matches = false;
          break;
        }
      }
      if (!matches) {
        break;
      }
      rids_.push_back(rid);
    }
  }
}

void IndexScanExecutor::Init() {
  rids_.clear();
  cursor_ = 0;
  table_info_ = exec_ctx_->GetCatalog()->GetTable(plan_->table_oid_);
  if (exec_ctx_->GetTransaction()->GetIsolationLevel() == IsolationLevel::SERIALIZABLE) {
    exec_ctx_->GetTransaction()->AppendScanPredicate(table_info_->oid_, plan_->filter_predicate_);
  }
  index_info_ = exec_ctx_->GetCatalog()->GetIndex(plan_->GetIndexOid());
  size_t key_size = 0;
  for (const auto &column : index_info_->key_schema_.GetColumns()) {
    key_size += column.GetStorageSize();
  }
  if (key_size <= 4) {
    CollectRids<4>();
  } else if (key_size <= 8) {
    CollectRids<8>();
  } else if (key_size <= 16) {
    CollectRids<16>();
  } else if (key_size <= 32) {
    CollectRids<32>();
  } else if (key_size <= 64) {
    CollectRids<64>();
  } else {
    throw ExecutionException("Index key is too large");
  }
  std::unordered_set<RID> seen;
  rids_.erase(std::remove_if(rids_.begin(), rids_.end(), [&seen](RID rid) { return !seen.insert(rid).second; }),
              rids_.end());
}

auto IndexScanExecutor::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
                             size_t batch_size) -> bool {
  tuple_batch->clear();
  rid_batch->clear();
  while (tuple_batch->size() < batch_size && cursor_ < rids_.size()) {
    auto rid = rids_[cursor_++];
    auto *txn_mgr = exec_ctx_->GetTransactionManager();
    auto [meta, base_tuple, undo_link] = GetTupleAndUndoLink(txn_mgr, table_info_->table_.get(), rid);
    auto undo_logs = CollectUndoLogs(rid, meta, base_tuple, undo_link, exec_ctx_->GetTransaction(), txn_mgr);
    if (!undo_logs.has_value()) {
      continue;
    }
    auto tuple = ReconstructTuple(&table_info_->schema_, base_tuple, meta, *undo_logs);
    if (!tuple.has_value()) {
      continue;
    }
    if (plan_->filter_predicate_ != nullptr) {
      auto result = plan_->filter_predicate_->Evaluate(&*tuple, table_info_->schema_);
      if (result.IsNull() || !result.GetAs<bool>()) {
        continue;
      }
    }
    tuple->SetRid(rid);
    tuple_batch->push_back(std::move(*tuple));
    rid_batch->push_back(rid);
  }
  return !tuple_batch->empty();
}

}  // namespace bustub
