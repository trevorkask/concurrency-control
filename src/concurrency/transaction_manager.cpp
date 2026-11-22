//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// transaction_manager.cpp
//
// Identification: src/concurrency/transaction_manager.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "concurrency/transaction_manager.h"

#include <memory>
#include <mutex>  // NOLINT
#include <optional>
#include <shared_mutex>
#include <unordered_map>
#include <unordered_set>

#include "catalog/catalog.h"
#include "catalog/column.h"
#include "catalog/schema.h"
#include "common/config.h"
#include "common/exception.h"
#include "common/macros.h"
#include "concurrency/transaction.h"
#include "execution/execution_common.h"
#include "storage/table/table_heap.h"
#include "storage/table/tuple.h"
#include "type/type_id.h"
#include "type/value.h"
#include "type/value_factory.h"

namespace bustub {

/**
 * Begins a new transaction.
 * @param isolation_level an optional isolation level of the transaction.
 * @return an initialized transaction
 */
auto TransactionManager::Begin(IsolationLevel isolation_level) -> Transaction * {
  std::unique_lock<std::shared_mutex> l(txn_map_mutex_);
  auto txn_id = next_txn_id_++;
  auto txn = std::make_unique<Transaction>(txn_id, isolation_level);
  auto *txn_ref = txn.get();
  txn_map_.insert(std::make_pair(txn_id, std::move(txn)));

  txn_ref->read_ts_ = last_commit_ts_.load();

  running_txns_.AddTxn(txn_ref->read_ts_);
  return txn_ref;
}

/** @brief Verify if a txn satisfies serializability. We will not test this function and you can change / remove it as
 * you want. */
auto TransactionManager::VerifyTxn(Transaction *txn) -> bool {
  if (txn->GetWriteSets().empty()) {
    return true;
  }
  for (const auto &[table_oid, predicates] : txn->GetScanPredicates()) {
    auto table_info = catalog_->GetTable(table_oid);
    const auto &scan_predicates = predicates;
    auto matches = [&](const std::optional<Tuple> &tuple) {
      if (!tuple.has_value()) {
        return false;
      }
      for (const auto &predicate : scan_predicates) {
        if (predicate == nullptr) {
          return true;
        }
        auto result = predicate->Evaluate(&*tuple, table_info->schema_);
        if (!result.IsNull() && result.GetAs<bool>()) {
          return true;
        }
      }
      return false;
    };
    auto *table = table_info->table_.get();
    for (auto iter = table->MakeIterator(); !iter.IsEnd(); ++iter) {
      auto [meta, tuple, link] = GetTupleAndUndoLink(this, table, iter.GetRID());
      if (meta.ts_ == txn->GetTransactionTempTs()) {
        continue;
      }
      while (meta.ts_ > txn->GetReadTs()) {
        std::optional<Tuple> after = meta.is_deleted_ ? std::nullopt : std::make_optional(tuple);
        std::optional<Tuple> before;
        std::optional<UndoLog> log;
        if (link.has_value() && link->IsValid()) {
          log = GetUndoLog(*link);
          before = ReconstructTuple(&table_info->schema_, tuple, meta, {*log});
        }
        if (meta.ts_ < TXN_START_ID && (matches(after) || matches(before))) {
          return false;
        }
        if (!log.has_value()) {
          break;
        }
        if (before.has_value()) {
          tuple = *before;
        }
        meta = TupleMeta{log->ts_, log->is_deleted_};
        link = log->prev_version_;
      }
    }
  }
  return true;
}

/**
 * Commits a transaction.
 * @param txn the transaction to commit, the txn will be managed by the txn manager so no need to delete it by
 * yourself
 */
auto TransactionManager::Commit(Transaction *txn) -> bool {
  std::unique_lock<std::mutex> commit_lck(commit_mutex_);

  const auto commit_ts = last_commit_ts_.load() + 1;

  if (txn->state_ != TransactionState::RUNNING) {
    throw Exception("txn not in running state");
  }

  if (txn->GetIsolationLevel() == IsolationLevel::SERIALIZABLE) {
    if (!VerifyTxn(txn)) {
      commit_lck.unlock();
      Abort(txn);
      return false;
    }
  }

  for (const auto &[table_oid, rids] : txn->GetWriteSets()) {
    auto table_info = catalog_->GetTable(table_oid);
    for (const auto &rid : rids) {
      auto meta = table_info->table_->GetTupleMeta(rid);
      meta.ts_ = commit_ts;
      table_info->table_->UpdateTupleMeta(meta, rid);
    }
  }

  std::unique_lock<std::shared_mutex> lck(txn_map_mutex_);

  txn->commit_ts_ = commit_ts;
  last_commit_ts_.store(commit_ts);

  txn->state_ = TransactionState::COMMITTED;
  running_txns_.UpdateCommitTs(txn->commit_ts_);
  running_txns_.RemoveTxn(txn->read_ts_);

  return true;
}

/**
 * Aborts a transaction
 * @param txn the transaction to abort, the txn will be managed by the txn manager so no need to delete it by yourself
 */
void TransactionManager::Abort(Transaction *txn) {
  if (txn->state_ != TransactionState::RUNNING && txn->state_ != TransactionState::TAINTED) {
    throw Exception("txn not in running / tainted state");
  }

  for (const auto &[table_oid, rids] : txn->GetWriteSets()) {
    auto table_info = catalog_->GetTable(table_oid);
    auto *table = table_info->table_.get();
    for (const auto &rid : rids) {
      auto guard = table->AcquireTablePageWriteLock(rid);
      auto *page = guard.AsMut<TablePage>();
      auto [meta, tuple] = table->GetTupleWithLockAcquired(rid, page);
      auto link = GetUndoLink(rid);
      if (link.has_value() && link->IsValid() && link->prev_txn_ == txn->GetTransactionId()) {
        auto log = txn->GetUndoLog(link->prev_log_idx_);
        auto restored = ReconstructTuple(&table_info->schema_, tuple, meta, {log});
        table->UpdateTupleInPlaceWithLockAcquired(TupleMeta{log.ts_, log.is_deleted_},
                                                  restored.has_value() ? *restored : tuple, rid, page);
        UpdateUndoLink(rid, log.prev_version_);
      } else {
        table->UpdateTupleInPlaceWithLockAcquired(TupleMeta{0, true}, tuple, rid, page);
        UpdateUndoLink(rid, std::nullopt);
      }
    }
  }

  std::unique_lock<std::shared_mutex> lck(txn_map_mutex_);
  txn->state_ = TransactionState::ABORTED;
  running_txns_.RemoveTxn(txn->read_ts_);
}

/** @brief Stop-the-world garbage collection. Will be called only when all transactions are not accessing the table
 * heap. */
void TransactionManager::GarbageCollection() {
  const auto watermark = GetWatermark();
  std::unordered_set<txn_id_t> needed_txns;
  for (const auto &table_name : catalog_->GetTableNames()) {
    auto table_info = catalog_->GetTable(table_name);
    auto *table = table_info->table_.get();
    for (auto iter = table->MakeIterator(); !iter.IsEnd(); ++iter) {
      auto [meta, tuple, link] = GetTupleAndUndoLink(this, table, iter.GetRID());
      if (meta.ts_ <= watermark) {
        continue;
      }
      while (link.has_value() && link->IsValid()) {
        needed_txns.insert(link->prev_txn_);
        auto log = GetUndoLog(*link);
        if (log.ts_ <= watermark) {
          break;
        }
        link = log.prev_version_;
      }
    }
  }
  std::unique_lock<std::shared_mutex> lock(txn_map_mutex_);
  for (auto iter = txn_map_.begin(); iter != txn_map_.end();) {
    auto state = iter->second->GetTransactionState();
    if ((state == TransactionState::COMMITTED || state == TransactionState::ABORTED) &&
        needed_txns.count(iter->first) == 0) {
      iter = txn_map_.erase(iter);
    } else {
      ++iter;
    }
  }
}

}  // namespace bustub
