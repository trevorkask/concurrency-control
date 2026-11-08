//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// hash_join_executor.h
//
// Identification: src/include/execution/executors/hash_join_executor.h
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#pragma once

#include <array>
#include <memory>
#include <optional>
#include <unordered_map>
#include <vector>

#include "execution/executor_context.h"
#include "execution/executors/abstract_executor.h"
#include "execution/plans/hash_join_plan.h"
#include "storage/table/tuple.h"

namespace bustub {

/**
 * HashJoinExecutor executes a nested-loop JOIN on two tables.
 */
class HashJoinExecutor : public AbstractExecutor {
 public:
  HashJoinExecutor(ExecutorContext *exec_ctx, const HashJoinPlanNode *plan,
                   std::unique_ptr<AbstractExecutor> &&left_child, std::unique_ptr<AbstractExecutor> &&right_child);

  ~HashJoinExecutor() override;

  void Init() override;

  auto Next(std::vector<bustub::Tuple> *tuple_batch, std::vector<bustub::RID> *rid_batch, size_t batch_size)
      -> bool override;

  /** @return The output schema for the join */
  auto GetOutputSchema() const -> const Schema & override { return plan_->OutputSchema(); };

 private:
  /** The HashJoin plan node to be executed. */
  const HashJoinPlanNode *plan_;

  struct JoinKey {
    std::vector<Value> values_;
    auto operator==(const JoinKey &other) const -> bool;
  };

  struct JoinKeyHash {
    auto operator()(const JoinKey &key) const -> size_t;
  };

  static constexpr size_t PARTITION_COUNT = 16;
  static constexpr size_t BUILD_BYTES = 4096;
  using Partitions = std::array<std::vector<page_id_t>, PARTITION_COUNT>;

  auto MakeKey(const Tuple &tuple, const Schema &schema, const std::vector<AbstractExpressionRef> &expressions) const
      -> std::optional<JoinKey>;
  void PartitionInput(AbstractExecutor *child, const std::vector<AbstractExpressionRef> &keys, Partitions *partitions,
                      bool keep_nulls);
  void AppendTuple(std::vector<page_id_t> *pages, const Tuple &tuple);
  void DeletePages(std::vector<page_id_t> *pages);
  void Cleanup();
  auto LoadBuildChunk() -> bool;
  auto ReadProbeTuple() -> bool;
  auto MakeJoinedTuple(const Tuple &left, const Tuple *right) const -> Tuple;

  std::unique_ptr<AbstractExecutor> left_child_;
  std::unique_ptr<AbstractExecutor> right_child_;
  BufferPoolManager *bpm_;
  Partitions left_partitions_;
  Partitions right_partitions_;
  size_t partition_{0};
  size_t left_page_{0};
  uint32_t left_slot_{0};
  size_t right_page_{0};
  uint32_t right_slot_{0};
  std::vector<Tuple> build_tuples_;
  std::vector<bool> matched_;
  std::unordered_map<JoinKey, std::vector<size_t>, JoinKeyHash> hash_table_;
  Tuple probe_tuple_;
  const std::vector<size_t> *matches_{nullptr};
  size_t match_offset_{0};
  size_t unmatched_offset_{0};
  bool build_ready_{false};
  bool probe_finished_{false};
  bool finished_{true};
};

}  // namespace bustub
