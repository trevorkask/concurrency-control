//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// external_merge_sort_executor.cpp
//
// Identification: src/execution/external_merge_sort_executor.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "execution/executors/external_merge_sort_executor.h"
#include <algorithm>
#include <optional>
#include <utility>
#include <vector>

#include "common/exception.h"
#include "common/macros.h"
#include "execution/plans/sort_plan.h"

namespace bustub {

void MergeSortRun::Iterator::SkipEmptyPages() {
  while (run_ != nullptr && page_index_ < run_->pages_.size()) {
    auto guard = run_->bpm_->ReadPage(run_->pages_[page_index_]);
    if (tuple_index_ < guard.As<IntermediateResultPage>()->GetTupleCount()) {
      return;
    }
    ++page_index_;
    tuple_index_ = 0;
  }
}

auto MergeSortRun::Iterator::operator++() -> Iterator & {
  if (run_ != nullptr && page_index_ < run_->pages_.size()) {
    ++tuple_index_;
    SkipEmptyPages();
  }
  return *this;
}

auto MergeSortRun::Iterator::operator*() -> Tuple {
  BUSTUB_ASSERT(run_ != nullptr && page_index_ < run_->pages_.size(), "Cannot read the end of a sort run");
  auto guard = run_->bpm_->ReadPage(run_->pages_[page_index_]);
  return guard.As<IntermediateResultPage>()->GetTuple(tuple_index_);
}

auto MergeSortRun::Begin() -> Iterator {
  Iterator iterator(this);
  iterator.SkipEmptyPages();
  return iterator;
}

auto MergeSortRun::End() -> Iterator {
  Iterator iterator(this);
  iterator.page_index_ = pages_.size();
  return iterator;
}

template <size_t K>
ExternalMergeSortExecutor<K>::ExternalMergeSortExecutor(ExecutorContext *exec_ctx, const SortPlanNode *plan,
                                                        std::unique_ptr<AbstractExecutor> &&child_executor)
    : AbstractExecutor(exec_ctx),
      plan_(plan),
      cmp_(plan->GetOrderBy()),
      child_executor_(std::move(child_executor)),
      bpm_(exec_ctx->GetBufferPoolManager()) {}

template <size_t K>
ExternalMergeSortExecutor<K>::~ExternalMergeSortExecutor() {
  Cleanup();
}

template <size_t K>
void ExternalMergeSortExecutor<K>::Cleanup() {
  iterator_ = MergeSortRun::Iterator{};
  result_ = MergeSortRun{};
  for (auto page_id : pages_) {
    bpm_->DeletePage(page_id);
  }
  pages_.clear();
  finished_ = true;
}

template <size_t K>
void ExternalMergeSortExecutor<K>::DeleteRun(const MergeSortRun &run) {
  for (auto page_id : run.GetPages()) {
    bpm_->DeletePage(page_id);
    pages_.erase(page_id);
  }
}

template <size_t K>
void ExternalMergeSortExecutor<K>::AppendTuple(std::vector<page_id_t> *pages, const Tuple &tuple) {
  if (!pages->empty()) {
    auto guard = bpm_->WritePage(pages->back());
    if (guard.AsMut<IntermediateResultPage>()->InsertTuple(tuple)) {
      return;
    }
  }
  auto page_id = bpm_->NewPage();
  pages_.insert(page_id);
  pages->push_back(page_id);
  auto guard = bpm_->WritePage(page_id);
  auto *page = guard.AsMut<IntermediateResultPage>();
  page->Init();
  if (!page->InsertTuple(tuple)) {
    throw ExecutionException("Tuple does not fit in a sort page");
  }
}

template <size_t K>
auto ExternalMergeSortExecutor<K>::WriteRun(std::vector<SortEntry> *entries) -> MergeSortRun {
  std::sort(entries->begin(), entries->end(), cmp_);
  std::vector<page_id_t> pages;
  for (const auto &entry : *entries) {
    AppendTuple(&pages, entry.second);
  }
  entries->clear();
  return MergeSortRun(std::move(pages), bpm_);
}

template <size_t K>
auto ExternalMergeSortExecutor<K>::MergeRuns(MergeSortRun &left, MergeSortRun &right) -> MergeSortRun {
  auto left_iterator = left.Begin();
  auto right_iterator = right.Begin();
  std::optional<SortEntry> left_entry;
  std::optional<SortEntry> right_entry;
  std::vector<page_id_t> pages;
  while (left_iterator != left.End() || right_iterator != right.End()) {
    if (!left_entry.has_value() && left_iterator != left.End()) {
      auto tuple = *left_iterator;
      left_entry.emplace(GenerateSortKey(tuple, plan_->GetOrderBy(), GetOutputSchema()), std::move(tuple));
    }
    if (!right_entry.has_value() && right_iterator != right.End()) {
      auto tuple = *right_iterator;
      right_entry.emplace(GenerateSortKey(tuple, plan_->GetOrderBy(), GetOutputSchema()), std::move(tuple));
    }
    if (left_entry.has_value() && (!right_entry.has_value() || !cmp_(*right_entry, *left_entry))) {
      AppendTuple(&pages, left_entry->second);
      ++left_iterator;
      left_entry.reset();
    } else {
      AppendTuple(&pages, right_entry->second);
      ++right_iterator;
      right_entry.reset();
    }
  }
  return MergeSortRun(std::move(pages), bpm_);
}

/** Initialize the external merge sort */
template <size_t K>
void ExternalMergeSortExecutor<K>::Init() {
  Cleanup();
  try {
    child_executor_->Init();
    std::vector<MergeSortRun> runs;
    std::vector<SortEntry> entries;
    IntermediateResultPage staging;
    staging.Init();
    std::vector<Tuple> tuples;
    std::vector<RID> rids;
    while (child_executor_->Next(&tuples, &rids, BUSTUB_BATCH_SIZE)) {
      for (auto &tuple : tuples) {
        if (!staging.InsertTuple(tuple)) {
          if (!entries.empty()) {
            runs.push_back(WriteRun(&entries));
          }
          staging.Init();
          if (!staging.InsertTuple(tuple)) {
            throw ExecutionException("Tuple does not fit in a sort page");
          }
        }
        entries.emplace_back(GenerateSortKey(tuple, plan_->GetOrderBy(), GetOutputSchema()), std::move(tuple));
      }
    }
    if (!entries.empty()) {
      runs.push_back(WriteRun(&entries));
    }
    while (runs.size() > 1) {
      std::vector<MergeSortRun> merged;
      for (size_t i = 0; i < runs.size(); i += 2) {
        if (i + 1 == runs.size()) {
          merged.push_back(std::move(runs[i]));
        } else {
          merged.push_back(MergeRuns(runs[i], runs[i + 1]));
          DeleteRun(runs[i]);
          DeleteRun(runs[i + 1]);
        }
      }
      runs = std::move(merged);
    }
    if (!runs.empty()) {
      result_ = std::move(runs.front());
      iterator_ = result_.Begin();
      finished_ = false;
    }
  } catch (...) {
    Cleanup();
    throw;
  }
}

/**
 * Yield the next tuple batch from the external merge sort.
 * @param[out] tuple_batch The next tuple batch produced by the external merge sort.
 * @param[out] rid_batch The next tuple RID batch produced by the external merge sort.
 * @param batch_size The number of tuples to be included in the batch (default: BUSTUB_BATCH_SIZE)
 * @return `true` if a tuple was produced, `false` if there are no more tuples
 */
template <size_t K>
auto ExternalMergeSortExecutor<K>::Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch,
                                        size_t batch_size) -> bool {
  tuple_batch->clear();
  rid_batch->clear();
  if (finished_) {
    return false;
  }
  while (tuple_batch->size() < batch_size && iterator_ != result_.End()) {
    tuple_batch->push_back(*iterator_);
    rid_batch->emplace_back();
    ++iterator_;
  }
  if (iterator_ == result_.End()) {
    Cleanup();
  }
  return !tuple_batch->empty();
}

template class ExternalMergeSortExecutor<2>;

}  // namespace bustub
