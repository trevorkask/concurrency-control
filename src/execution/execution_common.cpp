//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// execution_common.cpp
//
// Identification: src/execution/execution_common.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/execution_common.h"

#include "catalog/catalog.h"
#include "common/macros.h"
#include "concurrency/transaction_manager.h"
#include "fmt/core.h"
#include "storage/table/table_heap.h"

namespace bustub {

TupleComparator::TupleComparator(std::vector<OrderBy> order_bys) : order_bys_(std::move(order_bys)) {}

/** TODO(P3): Implement the comparison method */
auto TupleComparator::operator()(const SortEntry &entry_a, const SortEntry &entry_b) const -> bool {
  for (size_t i = 0; i < order_bys_.size(); ++i) {
    const auto &[direction, null_order, expression] = order_bys_[i];
    const auto &left = entry_a.first[i];
    const auto &right = entry_b.first[i];
    if (left.IsNull() && right.IsNull()) {
      continue;
    }
    if (left.IsNull() || right.IsNull()) {
      bool nulls_first = null_order == OrderByNullType::NULLS_FIRST ||
                         (null_order == OrderByNullType::DEFAULT && direction != OrderByType::DESC);
      return left.IsNull() == nulls_first;
    }
    if (left.CompareEquals(right) == CmpBool::CmpTrue) {
      continue;
    }
    return direction == OrderByType::DESC ? left.CompareGreaterThan(right) == CmpBool::CmpTrue
                                          : left.CompareLessThan(right) == CmpBool::CmpTrue;
  }
  return false;
}

/**
 * Generate sort key for a tuple based on the order by expressions.
 *
 * TODO(P3): Implement this method.
 */
auto GenerateSortKey(const Tuple &tuple, const std::vector<OrderBy> &order_bys, const Schema &schema) -> SortKey {
  SortKey key;
  key.reserve(order_bys.size());
  for (const auto &[direction, null_order, expression] : order_bys) {
    key.push_back(expression->Evaluate(&tuple, schema));
  }
  return key;
}

/**
 * Above are all you need for P3.
 * You can ignore the remaining part of this file until P4.
 */

/**
 * @brief Reconstruct a tuple by applying the provided undo logs from the base tuple. All logs in the undo_logs are
 * applied regardless of the timestamp
 *
 * @param schema The schema of the base tuple and the returned tuple.
 * @param base_tuple The base tuple to start the reconstruction from.
 * @param base_meta The metadata of the base tuple.
 * @param undo_logs The list of undo logs to apply during the reconstruction, the front is applied first.
 * @return An optional tuple that represents the reconstructed tuple. If the tuple is deleted as the result, returns
 * std::nullopt.
 */
auto ReconstructTuple(const Schema *schema, const Tuple &base_tuple, const TupleMeta &base_meta,
                      const std::vector<UndoLog> &undo_logs) -> std::optional<Tuple> {
  std::vector<Value> values;
  values.reserve(schema->GetColumnCount());
  for (uint32_t i = 0; i < schema->GetColumnCount(); i++) {
    values.push_back(base_tuple.GetValue(schema, i));
  }

  bool is_deleted = base_meta.is_deleted_;
  for (const auto &log : undo_logs) {
    is_deleted = log.is_deleted_;
    if (is_deleted) {
      continue;
    }
    std::vector<uint32_t> modified_columns;
    for (uint32_t i = 0; i < schema->GetColumnCount(); i++) {
      if (log.modified_fields_[i]) {
        modified_columns.push_back(i);
      }
    }
    auto undo_schema = Schema::CopySchema(schema, modified_columns);
    for (uint32_t i = 0; i < modified_columns.size(); i++) {
      values[modified_columns[i]] = log.tuple_.GetValue(&undo_schema, i);
    }
  }

  if (is_deleted) {
    return std::nullopt;
  }
  return Tuple(values, schema);
}

/**
 * @brief Collects the undo logs sufficient to reconstruct the tuple w.r.t. the txn.
 *
 * @param rid The RID of the tuple.
 * @param base_meta The metadata of the base tuple.
 * @param base_tuple The base tuple.
 * @param undo_link The undo link to the latest undo log.
 * @param txn The transaction.
 * @param txn_mgr The transaction manager.
 * @return An optional vector of undo logs to pass to ReconstructTuple(). std::nullopt if the tuple did not exist at the
 * time.
 */
auto CollectUndoLogs(RID rid, const TupleMeta &base_meta, const Tuple &base_tuple, std::optional<UndoLink> undo_link,
                     Transaction *txn, TransactionManager *txn_mgr) -> std::optional<std::vector<UndoLog>> {
  std::vector<UndoLog> logs;
  if (base_meta.ts_ <= txn->GetReadTs() || base_meta.ts_ == txn->GetTransactionTempTs()) {
    return logs;
  }
  while (undo_link.has_value() && undo_link->IsValid()) {
    auto log = txn_mgr->GetUndoLog(*undo_link);
    logs.push_back(log);
    if (log.ts_ <= txn->GetReadTs()) {
      return logs;
    }
    undo_link = log.prev_version_;
  }
  return std::nullopt;
}

/**
 * @brief Generates a new undo log as the transaction tries to modify this tuple at the first time.
 *
 * @param schema The schema of the table.
 * @param base_tuple The base tuple before the update, the one retrieved from the table heap. nullptr if the tuple is
 * deleted.
 * @param target_tuple The target tuple after the update. nullptr if this is a deletion.
 * @param ts The timestamp of the base tuple.
 * @param prev_version The undo link to the latest undo log of this tuple.
 * @return The generated undo log.
 */
auto GenerateNewUndoLog(const Schema *schema, const Tuple *base_tuple, const Tuple *target_tuple, timestamp_t ts,
                        UndoLink prev_version) -> UndoLog {
  UndoLog log{base_tuple == nullptr, std::vector<bool>(schema->GetColumnCount(), false), Tuple::Empty(), ts,
              prev_version};
  if (base_tuple == nullptr) {
    return log;
  }
  std::vector<uint32_t> columns;
  std::vector<Value> values;
  for (uint32_t i = 0; i < schema->GetColumnCount(); i++) {
    auto value = base_tuple->GetValue(schema, i);
    if (target_tuple == nullptr || !value.CompareExactlyEquals(target_tuple->GetValue(schema, i))) {
      log.modified_fields_[i] = true;
      columns.push_back(i);
      values.push_back(value);
    }
  }
  auto undo_schema = Schema::CopySchema(schema, columns);
  log.tuple_ = Tuple(values, &undo_schema);
  return log;
}

/**
 * @brief Generate the updated undo log to replace the old one, whereas the tuple is already modified by this txn once.
 *
 * @param schema The schema of the table.
 * @param base_tuple The base tuple before the update, the one retrieved from the table heap. nullptr if the tuple is
 * deleted.
 * @param target_tuple The target tuple after the update. nullptr if this is a deletion.
 * @param log The original undo log.
 * @return The updated undo log.
 */
auto GenerateUpdatedUndoLog(const Schema *schema, const Tuple *base_tuple, const Tuple *target_tuple,
                            const UndoLog &log) -> UndoLog {
  if (log.is_deleted_ || base_tuple == nullptr) {
    return log;
  }
  std::vector<uint32_t> old_columns;
  for (uint32_t i = 0; i < schema->GetColumnCount(); i++) {
    if (log.modified_fields_[i]) {
      old_columns.push_back(i);
    }
  }
  auto old_schema = Schema::CopySchema(schema, old_columns);
  auto updated = log;
  std::vector<uint32_t> columns;
  std::vector<Value> values;
  uint32_t old_index = 0;
  for (uint32_t i = 0; i < schema->GetColumnCount(); i++) {
    if (log.modified_fields_[i]) {
      columns.push_back(i);
      values.push_back(log.tuple_.GetValue(&old_schema, old_index++));
    } else {
      auto value = base_tuple->GetValue(schema, i);
      if (target_tuple == nullptr || !value.CompareExactlyEquals(target_tuple->GetValue(schema, i))) {
        updated.modified_fields_[i] = true;
        columns.push_back(i);
        values.push_back(value);
      }
    }
  }
  auto undo_schema = Schema::CopySchema(schema, columns);
  updated.tuple_ = Tuple(values, &undo_schema);
  return updated;
}

void InsertTupleWithIndexes(TransactionManager *txn_mgr, Transaction *txn, TableInfo *table_info,
                            const std::vector<std::shared_ptr<IndexInfo>> &indexes, const Tuple &tuple) {
  bool reused = false;
  for (const auto &index : indexes) {
    if (!index->is_primary_key_) {
      continue;
    }
    auto key = tuple.KeyFromTuple(table_info->schema_, index->key_schema_, index->index_->GetKeyAttrs());
    std::vector<RID> matches;
    index->index_->ScanKey(key, &matches, txn);
    if (!matches.empty()) {
      ModifyTuple(txn_mgr, txn, table_info, matches.front(), &tuple, true);
      reused = true;
      break;
    }
  }
  if (reused) {
    return;
  }
  auto rid = table_info->table_->InsertTuple(TupleMeta{txn->GetTransactionTempTs(), false}, tuple);
  if (!rid.has_value()) {
    throw ExecutionException("Could not insert tuple");
  }
  txn->AppendWriteSet(table_info->oid_, *rid);
  for (const auto &index : indexes) {
    auto key = tuple.KeyFromTuple(table_info->schema_, index->key_schema_, index->index_->GetKeyAttrs());
    if (!index->index_->InsertEntry(key, *rid, txn)) {
      txn->SetTainted();
      throw ExecutionException("Duplicate primary key");
    }
  }
}

void ModifyTuple(TransactionManager *txn_mgr, Transaction *txn, TableInfo *table_info, RID rid,
                 const Tuple *target_tuple, bool require_deleted) {
  auto *table = table_info->table_.get();
  auto guard = table->AcquireTablePageWriteLock(rid);
  auto *page = guard.AsMut<TablePage>();
  auto [meta, base_tuple] = table->GetTupleWithLockAcquired(rid, page);
  const auto temp_ts = txn->GetTransactionTempTs();
  if (meta.ts_ != temp_ts && meta.ts_ > txn->GetReadTs()) {
    txn->SetTainted();
    throw ExecutionException("Write-write conflict");
  }
  if (require_deleted && !meta.is_deleted_) {
    txn->SetTainted();
    throw ExecutionException("Duplicate primary key");
  }
  auto undo_link = txn_mgr->GetUndoLink(rid);
  if (meta.ts_ == temp_ts) {
    if (undo_link.has_value() && undo_link->IsValid() && undo_link->prev_txn_ == txn->GetTransactionId()) {
      auto log = txn->GetUndoLog(undo_link->prev_log_idx_);
      txn->ModifyUndoLog(
          undo_link->prev_log_idx_,
          GenerateUpdatedUndoLog(&table_info->schema_, meta.is_deleted_ ? nullptr : &base_tuple, target_tuple, log));
    }
  } else {
    auto log = GenerateNewUndoLog(&table_info->schema_, meta.is_deleted_ ? nullptr : &base_tuple, target_tuple,
                                  meta.ts_, undo_link.value_or(UndoLink{}));
    undo_link = txn->AppendUndoLog(log);
  }
  txn->AppendWriteSet(table_info->oid_, rid);
  table->UpdateTupleInPlaceWithLockAcquired(TupleMeta{temp_ts, target_tuple == nullptr},
                                            target_tuple == nullptr ? base_tuple : *target_tuple, rid, page);
  txn_mgr->UpdateUndoLink(rid, undo_link);
}

void TxnMgrDbg(const std::string &info, TransactionManager *txn_mgr, const TableInfo *table_info,
               TableHeap *table_heap) {
  fmt::println(stderr, "debug_hook: {}", info);
  const auto &schema = table_info->schema_;
  for (auto iter = table_heap->MakeIterator(); !iter.IsEnd(); ++iter) {
    auto rid = iter.GetRID();
    auto [meta, tuple, link] = GetTupleAndUndoLink(txn_mgr, table_heap, rid);
    fmt::println(stderr, "RID={}/{} ts={} deleted={} tuple={}", rid.GetPageId(), rid.GetSlotNum(), meta.ts_,
                 meta.is_deleted_, tuple.ToString(&schema));
    while (link.has_value() && link->IsValid()) {
      auto log = txn_mgr->GetUndoLogOptional(*link);
      if (!log.has_value()) {
        fmt::println(stderr, "  reclaimed undo log");
        break;
      }
      std::vector<uint32_t> columns;
      for (uint32_t i = 0; i < log->modified_fields_.size(); i++) {
        if (log->modified_fields_[i]) {
          columns.push_back(i);
        }
      }
      auto undo_schema = Schema::CopySchema(&schema, columns);
      fmt::println(stderr, "  txn{}@{} ts={} deleted={} tuple={}", link->prev_txn_ - TXN_START_ID, link->prev_log_idx_,
                   log->ts_, log->is_deleted_, log->tuple_.ToString(&undo_schema));
      link = log->prev_version_;
    }
  }
}

}  // namespace bustub
