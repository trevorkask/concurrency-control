#include <algorithm>
#include <array>
#include <cstring>
#include <memory>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "catalog/catalog.h"
#include "execution/executor_factory.h"
#include "execution/expressions/column_value_expression.h"
#include "execution/expressions/comparison_expression.h"
#include "execution/expressions/constant_value_expression.h"
#include "execution/expressions/logic_expression.h"
#include "execution/plans/hash_join_plan.h"
#include "execution/plans/nested_loop_join_plan.h"
#include "execution/plans/values_plan.h"
#include "gtest/gtest.h"
#include "optimizer/optimizer.h"
#include "storage/disk/disk_manager_memory.h"
#include "storage/page/intermediate_result_page.h"
#include "type/value_factory.h"

namespace bustub {

class JoinTestDiskManager : public DiskManagerUnlimitedMemory {
 public:
  void DeletePage(page_id_t page_id) override {
    EXPECT_TRUE(deleted_.insert(page_id).second);
    DiskManagerUnlimitedMemory::DeletePage(page_id);
  }

  std::unordered_set<page_id_t> deleted_;
};

class HashJoinExecutorTest : public ::testing::Test {
 protected:
  HashJoinExecutorTest()
      : bpm_(3, &disk_),
        catalog_(&bpm_, nullptr, nullptr),
        context_(nullptr, &catalog_, &bpm_, nullptr, nullptr, false) {}

  auto MakeValues(const std::vector<std::vector<Value>> &rows) -> AbstractPlanNodeRef {
    std::vector<std::vector<AbstractExpressionRef>> expressions;
    for (const auto &row : rows) {
      std::vector<AbstractExpressionRef> values;
      for (const auto &value : row) {
        values.push_back(std::make_shared<ConstantValueExpression>(value));
      }
      expressions.push_back(std::move(values));
    }
    return std::make_shared<ValuesPlanNode>(schema_, std::move(expressions));
  }

  auto MakeJoin(const std::vector<std::vector<Value>> &left, const std::vector<std::vector<Value>> &right,
                JoinType type) -> AbstractPlanNodeRef {
    auto left_plan = MakeValues(left);
    auto right_plan = MakeValues(right);
    auto output = std::make_shared<Schema>(NestedLoopJoinPlanNode::InferJoinSchema(*left_plan, *right_plan));
    std::vector<AbstractExpressionRef> keys;
    for (uint32_t i = 0; i < 2; ++i) {
      keys.push_back(std::make_shared<ColumnValueExpression>(0, i, schema_->GetColumn(i)));
    }
    return std::make_shared<HashJoinPlanNode>(output, left_plan, right_plan, keys, keys, type);
  }

  void CheckDeleted(page_id_t first) {
    auto end = bpm_.NewPage();
    for (auto page = first; page < end; ++page) {
      EXPECT_EQ(disk_.deleted_.count(page), 1);
      EXPECT_FALSE(bpm_.GetPinCount(page).has_value());
    }
  }

  void CheckJoin(const std::vector<std::vector<Value>> &left, const std::vector<std::vector<Value>> &right,
                 JoinType type) {
    std::vector<std::vector<std::string>> expected;
    for (const auto &lhs : left) {
      bool matched = false;
      for (const auto &rhs : right) {
        if (lhs[0].CompareEquals(rhs[0]) == CmpBool::CmpTrue && lhs[1].CompareEquals(rhs[1]) == CmpBool::CmpTrue) {
          matched = true;
          expected.push_back({lhs[0].ToString(), lhs[1].ToString(), lhs[2].ToString(), rhs[0].ToString(),
                              rhs[1].ToString(), rhs[2].ToString()});
        }
      }
      if (!matched && type == JoinType::LEFT) {
        expected.push_back(
            {lhs[0].ToString(), lhs[1].ToString(), lhs[2].ToString(), "integer_null", "varlen_null", "varlen_null"});
      }
    }
    std::sort(expected.begin(), expected.end());
    auto plan = MakeJoin(left, right, type);
    auto executor = ExecutorFactory::CreateExecutor(&context_, plan);
    for (size_t batch_size : {1, 7, 31}) {
      SCOPED_TRACE(batch_size);
      auto first_page = bpm_.NewPage() + 1;
      std::vector<Tuple> tuples;
      std::vector<RID> rids;
      executor->Init();
      executor->Next(&tuples, &rids, 1);
      executor->Init();
      EXPECT_FALSE(executor->Next(&tuples, &rids, 0));
      EXPECT_TRUE(tuples.empty());
      EXPECT_TRUE(rids.empty());
      std::vector<std::vector<std::string>> actual;
      while (executor->Next(&tuples, &rids, batch_size)) {
        ASSERT_FALSE(tuples.empty());
        ASSERT_LE(tuples.size(), batch_size);
        ASSERT_EQ(tuples.size(), rids.size());
        for (const auto &tuple : tuples) {
          std::vector<std::string> values;
          for (uint32_t i = 0; i < plan->OutputSchema().GetColumnCount(); ++i) {
            values.push_back(tuple.GetValue(&plan->OutputSchema(), i).ToString());
          }
          actual.push_back(std::move(values));
        }
        ASSERT_LE(actual.size(), expected.size());
      }
      std::sort(actual.begin(), actual.end());
      EXPECT_EQ(actual, expected);
      EXPECT_TRUE(tuples.empty());
      EXPECT_TRUE(rids.empty());
      EXPECT_FALSE(executor->Next(&tuples, &rids, batch_size));
      CheckDeleted(first_page);
    }
  }

  JoinTestDiskManager disk_;
  BufferPoolManager bpm_;
  Catalog catalog_;
  ExecutorContext context_;
  SchemaRef schema_ = std::make_shared<Schema>(
      std::vector<Column>{{"k", TypeId::INTEGER}, {"s", TypeId::VARCHAR, 32}, {"v", TypeId::VARCHAR, 10000}});
};

TEST_F(HashJoinExecutorTest, SpilledCompositeKeysAndNulls) {
  std::vector<std::vector<Value>> left;
  std::vector<std::vector<Value>> right;
  for (int i = 0; i < 240; ++i) {
    left.push_back({Value(TypeId::INTEGER, i % 11),
                    i % 17 == 0 ? ValueFactory::GetNullValueByType(TypeId::VARCHAR)
                                : ValueFactory::GetVarcharValue(std::to_string(i % 3)),
                    ValueFactory::GetVarcharValue(std::to_string(i) + std::string(300, 'x'))});
  }
  for (int i = 0; i < 180; ++i) {
    right.push_back({i % 19 == 0 ? ValueFactory::GetNullValueByType(TypeId::INTEGER) : Value(TypeId::INTEGER, i % 10),
                     ValueFactory::GetVarcharValue(std::to_string(i % 3)),
                     ValueFactory::GetVarcharValue(std::to_string(i) + std::string(200, 'y'))});
  }
  CheckJoin(left, right, JoinType::INNER);
  CheckJoin(left, right, JoinType::LEFT);
  EXPECT_GT(disk_.GetNumWrites(), 0);
}

TEST_F(HashJoinExecutorTest, SkewedPartitionsAndEmptyInputs) {
  std::vector<std::vector<Value>> left;
  std::vector<std::vector<Value>> right;
  for (int i = 0; i < 70; ++i) {
    left.push_back({Value(TypeId::INTEGER, 1), ValueFactory::GetVarcharValue("same"),
                    ValueFactory::GetVarcharValue(std::to_string(i) + std::string(200, 'x'))});
  }
  for (int i = 0; i < 25; ++i) {
    right.push_back({Value(TypeId::INTEGER, 1), ValueFactory::GetVarcharValue("same"),
                     ValueFactory::GetVarcharValue(std::to_string(i))});
  }
  CheckJoin(left, right, JoinType::LEFT);
  CheckJoin(left, {}, JoinType::LEFT);
  CheckJoin(left, {}, JoinType::INNER);
  CheckJoin({}, right, JoinType::LEFT);
}

TEST_F(HashJoinExecutorTest, CleanupOnDestructionAndFailure) {
  std::vector<std::vector<Value>> rows;
  for (int i = 0; i < 100; ++i) {
    rows.push_back({Value(TypeId::INTEGER, i), ValueFactory::GetVarcharValue("key"),
                    ValueFactory::GetVarcharValue(std::string(300, 'x'))});
  }
  auto first_page = bpm_.NewPage() + 1;
  {
    auto plan = MakeJoin(rows, rows, JoinType::INNER);
    auto executor = ExecutorFactory::CreateExecutor(&context_, plan);
    executor->Init();
    std::vector<Tuple> tuples;
    std::vector<RID> rids;
    ASSERT_TRUE(executor->Next(&tuples, &rids, 1));
  }
  CheckDeleted(first_page);
  rows.push_back({Value(TypeId::INTEGER, 1), ValueFactory::GetVarcharValue("key"),
                  ValueFactory::GetVarcharValue(std::string(BUSTUB_PAGE_SIZE, 'x'))});
  first_page = bpm_.NewPage() + 1;
  auto plan = MakeJoin(rows, {}, JoinType::LEFT);
  auto executor = ExecutorFactory::CreateExecutor(&context_, plan);
  EXPECT_THROW(executor->Init(), ExecutionException);
  CheckDeleted(first_page);
}

TEST_F(HashJoinExecutorTest, OptimizerConjunctionsAndFallback) {
  auto left = MakeValues({});
  auto right = MakeValues({});
  auto output = std::make_shared<Schema>(NestedLoopJoinPlanNode::InferJoinSchema(*left, *right));
  auto column = [&](uint32_t side, uint32_t index) -> AbstractExpressionRef {
    return std::make_shared<ColumnValueExpression>(side, index, schema_->GetColumn(index));
  };
  auto equal = [&](uint32_t index, bool flipped) -> AbstractExpressionRef {
    return std::make_shared<ComparisonExpression>(column(flipped ? 1 : 0, index), column(flipped ? 0 : 1, index),
                                                  ComparisonType::Equal);
  };
  auto predicate = std::make_shared<LogicExpression>(
      equal(0, true), std::make_shared<LogicExpression>(equal(1, false), equal(2, true), LogicType::And),
      LogicType::And);
  Optimizer optimizer(catalog_, false);
  auto optimized =
      optimizer.Optimize(std::make_shared<NestedLoopJoinPlanNode>(output, left, right, predicate, JoinType::LEFT));
  const auto *hash = dynamic_cast<const HashJoinPlanNode *>(optimized.get());
  ASSERT_NE(hash, nullptr);
  ASSERT_EQ(hash->LeftJoinKeyExpressions().size(), 3);
  ASSERT_EQ(hash->RightJoinKeyExpressions().size(), 3);
  EXPECT_EQ(hash->GetJoinType(), JoinType::LEFT);
  for (uint32_t i = 0; i < 3; ++i) {
    const auto &lhs = dynamic_cast<const ColumnValueExpression &>(*hash->LeftJoinKeyExpressions()[i]);
    const auto &rhs = dynamic_cast<const ColumnValueExpression &>(*hash->RightJoinKeyExpressions()[i]);
    EXPECT_EQ(lhs.GetTupleIdx(), 0);
    EXPECT_EQ(rhs.GetTupleIdx(), 0);
    EXPECT_EQ(lhs.GetColIdx(), i);
    EXPECT_EQ(rhs.GetColIdx(), i);
  }
  std::vector<AbstractExpressionRef> unsupported{
      std::make_shared<LogicExpression>(equal(0, false), equal(1, true), LogicType::Or),
      std::make_shared<LogicExpression>(
          equal(0, false), std::make_shared<ComparisonExpression>(column(0, 0), column(1, 0), ComparisonType::LessThan),
          LogicType::And),
      std::make_shared<ComparisonExpression>(column(0, 0), column(0, 0), ComparisonType::Equal)};
  for (const auto &condition : unsupported) {
    auto plan = std::make_shared<NestedLoopJoinPlanNode>(output, left, right, condition, JoinType::INNER);
    EXPECT_EQ(optimizer.Optimize(plan)->GetType(), PlanType::NestedLoopJoin);
  }
}

TEST(IntermediateResultPageTest, VariableLengthRoundTripAndCapacity) {
  Schema schema({Column("id", TypeId::INTEGER), Column("text", TypeId::VARCHAR, 10000)});
  IntermediateResultPage page;
  page.Init();
  std::vector<Tuple> tuples;
  for (int i = 0;; ++i) {
    Tuple tuple({Value(TypeId::INTEGER, i), ValueFactory::GetVarcharValue(std::string(71 + i % 13, 'x'))}, &schema);
    if (!page.InsertTuple(tuple)) {
      break;
    }
    tuples.push_back(tuple);
  }
  ASSERT_GT(tuples.size(), 20);
  ASSERT_EQ(page.GetTupleCount(), tuples.size());
  for (uint32_t i = 0; i < tuples.size(); ++i) {
    EXPECT_TRUE(IsTupleContentEqual(page.GetTuple(i), tuples[i]));
  }
  std::array<char, BUSTUB_PAGE_SIZE> before;
  std::memcpy(before.data(), &page, sizeof(page));
  Tuple oversized({Value(TypeId::INTEGER, 1), ValueFactory::GetVarcharValue(std::string(BUSTUB_PAGE_SIZE, 'z'))},
                  &schema);
  EXPECT_FALSE(page.InsertTuple(oversized));
  EXPECT_EQ(std::memcmp(before.data(), &page, sizeof(page)), 0);
  page.Init();
  EXPECT_EQ(page.GetTupleCount(), 0);
  Tuple exact(RID{}, before.data(), BUSTUB_PAGE_SIZE - 16);
  ASSERT_TRUE(page.InsertTuple(exact));
  EXPECT_FALSE(page.InsertTuple(Tuple{}));
  EXPECT_TRUE(IsTupleContentEqual(page.GetTuple(0), exact));
}

}
