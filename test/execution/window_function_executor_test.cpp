#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "catalog/catalog.h"
#include "execution/executor_factory.h"
#include "execution/expressions/arithmetic_expression.h"
#include "execution/expressions/column_value_expression.h"
#include "execution/expressions/constant_value_expression.h"
#include "execution/plans/values_plan.h"
#include "execution/plans/window_plan.h"
#include "gtest/gtest.h"
#include "storage/disk/disk_manager_memory.h"
#include "type/value_factory.h"

namespace bustub {

class WindowFunctionExecutorTest : public ::testing::Test {
 protected:
  using Window = WindowFunctionPlanNode::WindowFunction;
  using Type = WindowFunctionType;

  WindowFunctionExecutorTest()
      : bpm_(3, &disk_),
        catalog_(&bpm_, nullptr, nullptr),
        context_(nullptr, &catalog_, &bpm_, nullptr, nullptr, false) {}

  auto Col(uint32_t column) -> AbstractExpressionRef {
    return std::make_shared<ColumnValueExpression>(0, column, schema_->GetColumn(column));
  }

  auto Add(uint32_t column, int value) -> AbstractExpressionRef {
    return std::make_shared<ArithmeticExpression>(
        Col(column), std::make_shared<ConstantValueExpression>(Value(TypeId::INTEGER, value)), ArithmeticType::Plus);
  }

  auto Order(uint32_t column, OrderByType direction = OrderByType::ASC,
             OrderByNullType nulls = OrderByNullType::DEFAULT) -> OrderBy {
    return {direction, nulls, Col(column)};
  }

  auto MakePlan(const std::vector<std::vector<Value>> &rows, const std::vector<Window> &windows)
      -> AbstractPlanNodeRef {
    std::vector<std::vector<AbstractExpressionRef>> expressions;
    for (const auto &row : rows) {
      std::vector<AbstractExpressionRef> values;
      for (const auto &value : row) {
        values.push_back(std::make_shared<ConstantValueExpression>(value));
      }
      expressions.push_back(std::move(values));
    }
    auto child = std::make_shared<ValuesPlanNode>(schema_, std::move(expressions));
    std::vector<Column> output_columns{{"id", TypeId::INTEGER}, {"group", TypeId::VARCHAR, 32}};
    std::vector<AbstractExpressionRef> columns{Add(0, 100), Col(1)};
    std::vector<uint32_t> indexes;
    std::vector<std::vector<AbstractExpressionRef>> partitions;
    std::vector<std::vector<OrderBy>> orders;
    std::vector<AbstractExpressionRef> functions;
    std::vector<Type> types;
    for (const auto &window : windows) {
      indexes.push_back(columns.size());
      output_columns.emplace_back("window" + std::to_string(columns.size()), TypeId::INTEGER);
      columns.push_back(std::make_shared<ColumnValueExpression>(0, -1, Column{"placeholder", TypeId::INTEGER}));
      partitions.push_back(window.partition_by_);
      orders.push_back(window.order_by_);
      functions.push_back(window.function_);
      types.push_back(window.type_);
    }
    return std::make_shared<WindowFunctionPlanNode>(std::make_shared<Schema>(output_columns), child, indexes, columns,
                                                    partitions, orders, functions, types);
  }

  void CheckPlan(const AbstractPlanNodeRef &plan, const std::vector<std::string> &expected) {
    for (size_t batch_size : {1, 7, 20, 100}) {
      SCOPED_TRACE(batch_size);
      auto executor = ExecutorFactory::CreateExecutor(&context_, plan);
      std::vector<Tuple> tuples;
      std::vector<RID> rids;
      executor->Init();
      executor->Next(&tuples, &rids, 1);
      for (int run = 0; run < 2; ++run) {
        executor->Init();
        EXPECT_FALSE(executor->Next(&tuples, &rids, 0));
        EXPECT_TRUE(tuples.empty());
        EXPECT_TRUE(rids.empty());
        std::vector<std::string> actual;
        while (executor->Next(&tuples, &rids, batch_size)) {
          ASSERT_FALSE(tuples.empty());
          ASSERT_LE(tuples.size(), batch_size);
          ASSERT_EQ(tuples.size(), rids.size());
          for (const auto &tuple : tuples) {
            std::string row;
            for (uint32_t i = 0; i < plan->OutputSchema().GetColumnCount(); ++i) {
              auto value = tuple.GetValue(&plan->OutputSchema(), i);
              if (i != 0) {
                row += " ";
              }
              row += value.IsNull() ? "NULL" : value.ToString();
            }
            actual.push_back(std::move(row));
          }
        }
        EXPECT_EQ(actual, expected);
        EXPECT_TRUE(tuples.empty());
        EXPECT_TRUE(rids.empty());
        EXPECT_FALSE(executor->Next(&tuples, &rids, batch_size));
      }
    }
  }

  auto Int(int value) -> Value { return ValueFactory::GetIntegerValue(value); }
  auto Text(const std::string &value) -> Value { return ValueFactory::GetVarcharValue(value); }

  DiskManagerUnlimitedMemory disk_;
  BufferPoolManager bpm_;
  Catalog catalog_;
  ExecutorContext context_;
  SchemaRef schema_ = std::make_shared<Schema>(std::vector<Column>{
      {"id", TypeId::INTEGER}, {"group", TypeId::VARCHAR, 32}, {"sort", TypeId::INTEGER}, {"value", TypeId::INTEGER}});
};

TEST_F(WindowFunctionExecutorTest, WholePartitionsAndNullKeys) {
  auto null = ValueFactory::GetNullValueByType(TypeId::INTEGER);
  auto null_text = ValueFactory::GetNullValueByType(TypeId::VARCHAR);
  std::vector<std::vector<Value>> rows{{Int(5), null_text, Int(1), null},   {Int(2), Text("a"), Int(1), Int(5)},
                                       {Int(6), null_text, Int(1), Int(7)}, {Int(1), Text("a"), Int(2), null},
                                       {Int(3), Text("b"), null, null},     {Int(4), Text("b"), null, null}};
  std::vector<Window> windows;
  for (auto type :
       {Type::CountStarAggregate, Type::CountAggregate, Type::SumAggregate, Type::MinAggregate, Type::MaxAggregate}) {
    windows.push_back({Col(3), type, {Col(1), Col(2)}, {}});
  }
  windows.push_back({Col(3), Type::SumAggregate, {}, {}});
  CheckPlan(MakePlan(rows, windows),
            {"105 NULL 2 1 7 7 7 12", "102 a 1 1 5 5 5 12", "106 NULL 2 1 7 7 7 12", "101 a 1 0 NULL NULL NULL 12",
             "103 b 2 0 NULL NULL NULL 12", "104 b 2 0 NULL NULL NULL 12"});
}

TEST_F(WindowFunctionExecutorTest, RunningAggregatesAndExpressions) {
  auto null = ValueFactory::GetNullValueByType(TypeId::INTEGER);
  auto null_text = ValueFactory::GetNullValueByType(TypeId::VARCHAR);
  std::vector<std::vector<Value>> rows{{Int(4), Text("b"), Int(4), null},    {Int(1), Text("a"), Int(1), null},
                                       {Int(5), Text("a"), Int(5), Int(-2)}, {Int(3), Text("a"), Int(3), Int(5)},
                                       {Int(2), Text("b"), Int(2), Int(10)}, {Int(6), null_text, Int(6), Int(7)}};
  std::vector<OrderBy> order{Order(2, OrderByType::DESC)};
  std::vector<Window> windows;
  for (auto type :
       {Type::CountStarAggregate, Type::CountAggregate, Type::SumAggregate, Type::MinAggregate, Type::MaxAggregate}) {
    windows.push_back({Col(3), type, {Col(1)}, order});
  }
  windows.push_back({Col(3), Type::CountStarAggregate, {}, order});
  windows.push_back({Add(3, 1), Type::SumAggregate, {Col(1)}, order});
  CheckPlan(MakePlan(rows, windows),
            {"106 NULL 1 1 7 7 7 1 8", "105 a 1 1 -2 -2 -2 2 -1", "104 b 1 0 NULL NULL NULL 3 NULL",
             "103 a 2 2 3 -2 5 4 5", "102 b 2 1 10 10 10 5 11", "101 a 3 2 3 -2 5 6 5"});
}

TEST_F(WindowFunctionExecutorTest, RanksWithTiesAndNullOrdering) {
  auto null = ValueFactory::GetNullValueByType(TypeId::INTEGER);
  std::vector<std::vector<Value>> rows{{Int(0), Text("a"), null, Int(1)},   {Int(1), Text("b"), null, Int(1)},
                                       {Int(2), Text("a"), null, Int(1)},   {Int(3), Text("a"), Int(2), Int(3)},
                                       {Int(4), Text("a"), Int(2), Int(3)}, {Int(5), Text("b"), Int(2), Int(3)},
                                       {Int(6), Text("a"), Int(1), Int(4)}, {Int(7), Text("a"), Int(1), Int(5)}};
  const std::vector<std::vector<int>> row_orders{
      {0, 1, 2, 6, 7, 3, 4, 5}, {6, 7, 3, 4, 5, 0, 1, 2}, {0, 1, 2, 3, 4, 5, 6, 7}, {3, 4, 5, 6, 7, 0, 1, 2}};
  const std::vector<std::vector<int>> partition_ranks{
      {1, 1, 1, 5, 5, 2, 3, 4}, {5, 2, 5, 3, 3, 1, 1, 2}, {1, 1, 1, 3, 3, 2, 5, 6}, {5, 2, 5, 1, 1, 1, 3, 4}};
  const std::vector<std::vector<int>> global_ranks{
      {1, 1, 1, 6, 6, 6, 4, 5}, {6, 6, 6, 3, 3, 3, 1, 2}, {1, 1, 1, 4, 4, 4, 7, 8}, {6, 6, 6, 1, 1, 1, 4, 5}};
  for (auto direction : {OrderByType::DEFAULT, OrderByType::ASC, OrderByType::DESC}) {
    for (auto nulls : {OrderByNullType::DEFAULT, OrderByNullType::NULLS_FIRST, OrderByNullType::NULLS_LAST}) {
      bool descending = direction == OrderByType::DESC;
      bool nulls_first = nulls == OrderByNullType::NULLS_FIRST || (nulls == OrderByNullType::DEFAULT && !descending);
      auto scenario = (descending ? 2 : 0) + (nulls_first ? 0 : 1);
      std::vector<OrderBy> order{Order(2, direction, nulls), Order(3)};
      std::vector<std::string> expected;
      for (auto id : row_orders[scenario]) {
        expected.push_back(std::to_string(id + 100) + " " + rows[id][1].ToString() + " " +
                           std::to_string(partition_ranks[scenario][id]) + " " +
                           std::to_string(global_ranks[scenario][id]));
      }
      CheckPlan(MakePlan(rows, {{nullptr, Type::Rank, {Col(1)}, order}, {nullptr, Type::Rank, {}, order}}), expected);
    }
  }
}

TEST_F(WindowFunctionExecutorTest, PartitionsAcrossBatches) {
  std::vector<std::vector<Value>> rows;
  for (int id = 140; id >= 0; --id) {
    rows.push_back({Int(id), Text(std::to_string(id % 3)), Int(id), Int(id)});
  }
  std::vector<OrderBy> order{Order(2)};
  std::vector<std::string> expected;
  for (int id = 0; id < 141; ++id) {
    expected.push_back(std::to_string(id + 100) + " " + std::to_string(id % 3) + " " + std::to_string(id / 3 + 1) +
                       " " + std::to_string(id + 1));
  }
  CheckPlan(MakePlan(rows, {{nullptr, Type::CountStarAggregate, {Col(1)}, order}, {nullptr, Type::Rank, {}, order}}),
            expected);
}

TEST_F(WindowFunctionExecutorTest, EmptyAndSingleRow) {
  std::vector<Window> windows;
  for (auto type : {Type::CountStarAggregate, Type::CountAggregate, Type::SumAggregate, Type::MinAggregate,
                    Type::MaxAggregate, Type::Rank}) {
    windows.push_back({Col(3), type, {}, {Order(2)}});
  }
  CheckPlan(MakePlan({}, windows), {});
  CheckPlan(MakePlan({{Int(0), Text("a"), Int(0), ValueFactory::GetNullValueByType(TypeId::INTEGER)}}, windows),
            {"100 a 1 0 NULL NULL NULL 1"});
}

}
