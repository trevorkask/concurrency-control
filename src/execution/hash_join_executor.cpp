//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// hash_join_executor.cpp
//
// Identification: src/execution/hash_join_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/hash_join_executor.h"
#include <utility>

#include "common/exception.h"
#include "common/util/hash_util.h"
#include "storage/page/intermediate_result_page.h"
#include "type/value_factory.h"

namespace bustub {

/**
 * Construct a new HashJoinExecutor instance.
 * @param exec_ctx The executor context
 * @param plan The HashJoin join plan to be executed
 * @param left_child The child executor that produces tuples for the left side of join
 * @param right_child The child executor that produces tuples for the right side of join
 */
HashJoinExecutor::HashJoinExecutor(ExecutorContext *exec_ctx, const HashJoinPlanNode *plan,
                                   std::unique_ptr<AbstractExecutor> &&left_child,
                                   std::unique_ptr<AbstractExecutor> &&right_child)
    : AbstractExecutor(exec_ctx),
      plan_(plan),
      left_child_(std::move(left_child)),
      right_child_(std::move(right_child)),
      bpm_(exec_ctx->GetBufferPoolManager()) {
  if (plan->GetJoinType() != JoinType::LEFT && plan->GetJoinType() != JoinType::INNER) {
    // Note for Spring 2025: You ONLY need to implement left join and inner join.
    throw bustub::NotImplementedException(fmt::format("join type {} not supported", plan->GetJoinType()));
  }
}

HashJoinExecutor::~HashJoinExecutor() { Cleanup(); }

auto HashJoinExecutor::JoinKey::operator==(const JoinKey &other) const -> bool {
  if (values_.size() != other.values_.size()) {
    return false;
  }
  for (size_t i = 0; i < values_.size(); ++i) {
    if (values_[i].CompareEquals(other.values_[i]) != CmpBool::CmpTrue) {
      return false;
    }
  }
  return true;
}

auto HashJoinExecutor::JoinKeyHash::operator()(const JoinKey &key) const -> size_t {
  size_t hash = 0;
  for (const auto &value : key.values_) {
    hash = HashUtil::CombineHashes(hash, HashUtil::HashValue(&value));
  }
  return hash;
}

auto HashJoinExecutor::MakeKey(const Tuple &tuple, const Schema &schema,
                               const std::vector<AbstractExpressionRef> &expressions) const -> std::optional<JoinKey> {
  JoinKey key;
  for (const auto &expression : expressions) {
    auto value = expression->Evaluate(&tuple, schema);
    if (value.IsNull()) {
      return std::nullopt;
    }
    key.values_.push_back(std::move(value));
  }
  return key;
}

void HashJoinExecutor::AppendTuple(std::vector<page_id_t> *pages, const Tuple &tuple) {
  if (!pages->empty()) {
    auto guard = bpm_->WritePage(pages->back());
    if (guard.AsMut<IntermediateResultPage>()->InsertTuple(tuple)) {
      return;
    }
  }
  auto page_id = bpm_->NewPage();
  pages->push_back(page_id);
  auto guard = bpm_->WritePage(page_id);
  auto *page = guard.AsMut<IntermediateResultPage>();
  page->Init();
  if (!page->InsertTuple(tuple)) {
    throw ExecutionException("Tuple does not fit in an intermediate page");
  }
}

void HashJoinExecutor::PartitionInput(AbstractExecutor *child, const std::vector<AbstractExpressionRef> &keys,
                                      Partitions *partitions, bool keep_nulls) {
  child->Init();
  JoinKeyHash hasher;
  std::vector<Tuple> tuples;
  std::vector<RID> rids;
  while (child->Next(&tuples, &rids, BUSTUB_BATCH_SIZE)) {
    for (const auto &tuple : tuples) {
      auto key = MakeKey(tuple, child->GetOutputSchema(), keys);
      if (!key.has_value() && !keep_nulls) {
        continue;
      }
      auto partition = key.has_value() ? hasher(*key) % PARTITION_COUNT : 0;
      AppendTuple(&(*partitions)[partition], tuple);
    }
  }
}

void HashJoinExecutor::DeletePages(std::vector<page_id_t> *pages) {
  for (auto page_id : *pages) {
    if (page_id != INVALID_PAGE_ID) {
      bpm_->DeletePage(page_id);
    }
  }
  pages->clear();
}

void HashJoinExecutor::Cleanup() {
  matches_ = nullptr;
  hash_table_.clear();
  build_tuples_.clear();
  matched_.clear();
  for (auto &pages : left_partitions_) {
    DeletePages(&pages);
  }
  for (auto &pages : right_partitions_) {
    DeletePages(&pages);
  }
  build_ready_ = false;
  finished_ = true;
}

auto HashJoinExecutor::LoadBuildChunk() -> bool {
  matches_ = nullptr;
  hash_table_.clear();
  build_tuples_.clear();
  matched_.clear();
  while (partition_ < PARTITION_COUNT) {
    auto &pages = left_partitions_[partition_];
    if (left_page_ == pages.size()) {
      DeletePages(&pages);
      DeletePages(&right_partitions_[partition_]);
      ++partition_;
      left_page_ = 0;
      left_slot_ = 0;
      continue;
    }
    size_t bytes = 0;
    while (left_page_ < pages.size()) {
      auto guard = bpm_->ReadPage(pages[left_page_]);
      const auto *page = guard.As<IntermediateResultPage>();
      bool full = false;
      while (left_slot_ < page->GetTupleCount()) {
        auto tuple = page->GetTuple(left_slot_);
        if (!build_tuples_.empty() && bytes + tuple.GetLength() > BUILD_BYTES) {
          full = true;
          break;
        }
        bytes += tuple.GetLength();
        ++left_slot_;
        auto key = MakeKey(tuple, left_child_->GetOutputSchema(), plan_->LeftJoinKeyExpressions());
        if (key.has_value()) {
          hash_table_[std::move(*key)].push_back(build_tuples_.size());
        }
        build_tuples_.push_back(std::move(tuple));
      }
      if (full) {
        break;
      }
      guard.Drop();
      bpm_->DeletePage(pages[left_page_]);
      pages[left_page_++] = INVALID_PAGE_ID;
      left_slot_ = 0;
    }
    matched_.assign(build_tuples_.size(), false);
    right_page_ = 0;
    right_slot_ = 0;
    match_offset_ = 0;
    unmatched_offset_ = 0;
    probe_finished_ = false;
    build_ready_ = true;
    return true;
  }
  return false;
}

auto HashJoinExecutor::ReadProbeTuple() -> bool {
  const auto &pages = right_partitions_[partition_];
  while (right_page_ < pages.size()) {
    auto guard = bpm_->ReadPage(pages[right_page_]);
    const auto *page = guard.As<IntermediateResultPage>();
    if (right_slot_ < page->GetTupleCount()) {
      probe_tuple_ = page->GetTuple(right_slot_++);
      return true;
    }
    ++right_page_;
    right_slot_ = 0;
  }
  return false;
}

auto HashJoinExecutor::MakeJoinedTuple(const Tuple &left, const Tuple *right) const -> Tuple {
  const auto &left_schema = left_child_->GetOutputSchema();
  const auto &right_schema = right_child_->GetOutputSchema();
  std::vector<Value> values;
  values.reserve(GetOutputSchema().GetColumnCount());
  for (uint32_t i = 0; i < left_schema.GetColumnCount(); ++i) {
    values.push_back(left.GetValue(&left_schema, i));
  }
  for (uint32_t i = 0; i < right_schema.GetColumnCount(); ++i) {
    values.push_back(right == nullptr ? ValueFactory::GetNullValueByType(right_schema.GetColumn(i).GetType())
                                      : right->GetValue(&right_schema, i));
  }
  return Tuple(values, &GetOutputSchema());
}

/** Initialize the join */
void HashJoinExecutor::Init() {
  Cleanup();
  partition_ = 0;
  left_page_ = 0;
  left_slot_ = 0;
  try {
    PartitionInput(left_child_.get(), plan_->LeftJoinKeyExpressions(), &left_partitions_,
                   plan_->GetJoinType() == JoinType::LEFT);
    PartitionInput(right_child_.get(), plan_->RightJoinKeyExpressions(), &right_partitions_, false);
    finished_ = false;
  } catch (...) {
    Cleanup();
    throw;
  }
}

/**
 * Yield the next tuple batch from the hash join.
 * @param[out] tuple_batch The next tuple batch produced by the hash join
 * @param[out] rid_batch The next tuple RID batch produced by the hash join
 * @param batch_size The number of tuples to be included in the batch (default: BUSTUB_BATCH_SIZE)
 * @return `true` if a tuple was produced, `false` if there are no more tuples
 */
auto HashJoinExecutor::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
                            size_t batch_size) -> bool {
  tuple_batch->clear();
  rid_batch->clear();
  while (tuple_batch->size() < batch_size && !finished_) {
    if (!build_ready_ && !LoadBuildChunk()) {
      Cleanup();
      break;
    }
    if (matches_ != nullptr && match_offset_ < matches_->size()) {
      auto index = (*matches_)[match_offset_++];
      matched_[index] = true;
      tuple_batch->push_back(MakeJoinedTuple(build_tuples_[index], &probe_tuple_));
      rid_batch->emplace_back();
      continue;
    }
    matches_ = nullptr;
    if (!probe_finished_) {
      if (ReadProbeTuple()) {
        auto key = MakeKey(probe_tuple_, right_child_->GetOutputSchema(), plan_->RightJoinKeyExpressions());
        if (key.has_value()) {
          auto it = hash_table_.find(*key);
          if (it != hash_table_.end()) {
            matches_ = &it->second;
            match_offset_ = 0;
          }
        }
        continue;
      }
      probe_finished_ = true;
    }
    if (plan_->GetJoinType() == JoinType::LEFT) {
      while (unmatched_offset_ < build_tuples_.size() && matched_[unmatched_offset_]) {
        ++unmatched_offset_;
      }
      if (unmatched_offset_ < build_tuples_.size()) {
        tuple_batch->push_back(MakeJoinedTuple(build_tuples_[unmatched_offset_++], nullptr));
        rid_batch->emplace_back();
        continue;
      }
    }
    build_ready_ = false;
  }
  return !tuple_batch->empty();
}

}  // namespace bustub
