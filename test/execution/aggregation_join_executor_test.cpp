#include <algorithm>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/bustub_instance.h"
#include "execution/executor_factory.h"
#include "execution/expressions/column_value_expression.h"
#include "execution/expressions/comparison_expression.h"
#include "execution/expressions/constant_value_expression.h"
#include "execution/plans/aggregation_plan.h"
#include "execution/plans/nested_index_join_plan.h"
#include "execution/plans/nested_loop_join_plan.h"
#include "execution/plans/values_plan.h"
#include "gtest/gtest.h"
#include "type/value_factory.h"

namespace bustub {

class AggregationJoinExecutorTest : public ::testing::Test {
 protected:
  AggregationJoinExecutorTest()
      : context_(nullptr, db_.catalog_.get(), db_.buffer_pool_manager_.get(), db_.txn_manager_.get(),
                 db_.lock_manager_.get(), false) {}

  auto MakeValues(const SchemaRef &schema, const std::vector<std::vector<Value>> &rows) -> AbstractPlanNodeRef {
    std::vector<std::vector<AbstractExpressionRef>> expressions;
    for (const auto &row : rows) {
      std::vector<AbstractExpressionRef> values;
      for (const auto &value : row) {
        values.push_back(std::make_shared<ConstantValueExpression>(value));
      }
      expressions.push_back(std::move(values));
    }
    return std::make_shared<ValuesPlanNode>(schema, std::move(expressions));
  }

  void CheckBatches(const AbstractPlanNodeRef &plan, std::vector<std::vector<std::string>> expected) {
    std::sort(expected.begin(), expected.end());
    auto executor = ExecutorFactory::CreateExecutor(&context_, plan);
    std::vector<Tuple> tuples;
    std::vector<RID> rids;
    for (size_t batch_size : {1, 7, 20, 100}) {
      SCOPED_TRACE(batch_size);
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
          std::vector<std::string> row;
          for (uint32_t i = 0; i < plan->OutputSchema().GetColumnCount(); ++i) {
            row.push_back(tuple.GetValue(&plan->OutputSchema(), i).ToString());
          }
          actual.push_back(std::move(row));
        }
        ASSERT_LE(actual.size(), expected.size());
      }
      std::sort(actual.begin(), actual.end());
      EXPECT_EQ(actual, expected);
      EXPECT_TRUE(tuples.empty());
      EXPECT_TRUE(rids.empty());
      EXPECT_FALSE(executor->Next(&tuples, &rids, batch_size));
    }
  }

  BusTubInstance db_;
  ExecutorContext context_;
};

TEST_F(AggregationJoinExecutorTest, GroupedNullsAndEmptyAggregates) {
  auto schema = std::make_shared<Schema>(std::vector<Column>{{"g", TypeId::INTEGER}, {"v", TypeId::INTEGER}});
  auto null = ValueFactory::GetNullValueByType(TypeId::INTEGER);
  std::vector<std::vector<Value>> rows{{null, null}, {null, null}, {null, null}};
  std::vector<std::vector<std::string>> expected{
      {"integer_null", "3", "0", "integer_null", "integer_null", "integer_null"}};
  for (int i = 0; i < 30; ++i) {
    rows.push_back({Value(TypeId::INTEGER, i), Value(TypeId::INTEGER, i)});
    rows.push_back({Value(TypeId::INTEGER, i), null});
    rows.push_back({Value(TypeId::INTEGER, i), Value(TypeId::INTEGER, i + 1)});
    expected.push_back(
        {std::to_string(i), "3", "2", std::to_string(2 * i + 1), std::to_string(i), std::to_string(i + 1)});
  }
  auto group = std::make_shared<ColumnValueExpression>(0, 0, schema->GetColumn(0));
  auto value = std::make_shared<ColumnValueExpression>(0, 1, schema->GetColumn(1));
  std::vector<AbstractExpressionRef> aggregates{std::make_shared<ConstantValueExpression>(Value(TypeId::INTEGER, 1)),
                                                value, value, value, value};
  std::vector<AggregationType> types{AggregationType::CountStarAggregate, AggregationType::CountAggregate,
                                     AggregationType::SumAggregate, AggregationType::MinAggregate,
                                     AggregationType::MaxAggregate};
  std::vector<AbstractExpressionRef> groups{group};
  auto output = std::make_shared<Schema>(AggregationPlanNode::InferAggSchema(groups, aggregates, types));
  auto plan = std::make_shared<AggregationPlanNode>(output, MakeValues(schema, rows), groups, aggregates, types);
  CheckBatches(plan, expected);

  auto empty = MakeValues(schema, {});
  CheckBatches(std::make_shared<AggregationPlanNode>(output, empty, groups, aggregates, types), {});
  groups.clear();
  output = std::make_shared<Schema>(AggregationPlanNode::InferAggSchema(groups, aggregates, types));
  CheckBatches(std::make_shared<AggregationPlanNode>(output, empty, groups, aggregates, types),
               {{"0", "integer_null", "integer_null", "integer_null", "integer_null"}});
}

TEST_F(AggregationJoinExecutorTest, NestedLoopDuplicatesAndEmptyInputs) {
  auto left_schema = std::make_shared<Schema>(std::vector<Column>{{"l", TypeId::INTEGER}});
  auto right_schema =
      std::make_shared<Schema>(std::vector<Column>{{"r", TypeId::INTEGER}, {"text", TypeId::VARCHAR, 32}});
  auto null = ValueFactory::GetNullValueByType(TypeId::INTEGER);
  std::vector<std::vector<Value>> left_rows;
  std::vector<std::vector<Value>> right_rows;
  std::vector<std::vector<std::string>> expected;
  for (int i = 0; i < 23; ++i) {
    left_rows.push_back({Value(TypeId::INTEGER, 1)});
    for (int j = 0; j < 25; ++j) {
      expected.push_back({"1", "1", std::to_string(j)});
    }
  }
  left_rows.push_back({Value(TypeId::INTEGER, 2)});
  left_rows.push_back({null});
  for (int j = 0; j < 25; ++j) {
    right_rows.push_back({Value(TypeId::INTEGER, 1), ValueFactory::GetVarcharValue(std::to_string(j))});
  }
  right_rows.push_back({null, ValueFactory::GetVarcharValue("null key")});
  auto left = MakeValues(left_schema, left_rows);
  auto right = MakeValues(right_schema, right_rows);
  auto predicate = std::make_shared<ComparisonExpression>(
      std::make_shared<ColumnValueExpression>(0, 0, left_schema->GetColumn(0)),
      std::make_shared<ColumnValueExpression>(1, 0, right_schema->GetColumn(0)), ComparisonType::Equal);
  auto output = std::make_shared<Schema>(NestedLoopJoinPlanNode::InferJoinSchema(*left, *right));
  CheckBatches(std::make_shared<NestedLoopJoinPlanNode>(output, left, right, predicate, JoinType::INNER), expected);
  expected.push_back({"2", "integer_null", "varlen_null"});
  expected.push_back({"integer_null", "integer_null", "varlen_null"});
  CheckBatches(std::make_shared<NestedLoopJoinPlanNode>(output, left, right, predicate, JoinType::LEFT), expected);

  auto empty_right = MakeValues(right_schema, {});
  CheckBatches(std::make_shared<NestedLoopJoinPlanNode>(output, left, empty_right, predicate, JoinType::INNER), {});
  expected.clear();
  for (const auto &row : left_rows) {
    expected.push_back({row[0].ToString(), "integer_null", "varlen_null"});
  }
  CheckBatches(std::make_shared<NestedLoopJoinPlanNode>(output, left, empty_right, predicate, JoinType::LEFT),
               expected);
  CheckBatches(
      std::make_shared<NestedLoopJoinPlanNode>(output, MakeValues(left_schema, {}), right, predicate, JoinType::LEFT),
      {});
}

TEST_F(AggregationJoinExecutorTest, IndexJoinNullAndDeletedMatches) {
  NoopWriter writer;
  ASSERT_TRUE(db_.ExecuteSql("create table t(k int, v varchar(32));", writer));
  ASSERT_TRUE(db_.ExecuteSql("create index tk on t(k);", writer));
  ASSERT_TRUE(db_.ExecuteSql("insert into t values (1, 'one'), (2, 'two');", writer));
  auto table = db_.catalog_->GetTable("t");
  auto index = db_.catalog_->GetIndex("tk", "t");
  std::vector<RID> matches;
  index->index_->ScanKey(Tuple({Value(TypeId::INTEGER, 2)}, &index->key_schema_), &matches, nullptr);
  ASSERT_EQ(matches.size(), 1);
  table->table_->UpdateTupleMeta(TupleMeta{0, true}, matches[0]);

  auto left_schema = std::make_shared<Schema>(std::vector<Column>{{"l", TypeId::INTEGER}});
  auto inner_schema = std::make_shared<Schema>(table->schema_);
  std::vector<std::vector<Value>> rows;
  std::vector<std::vector<std::string>> expected;
  for (int i = 0; i < 45; ++i) {
    rows.push_back({Value(TypeId::INTEGER, 1)});
    expected.push_back({"1", "1", "one"});
  }
  rows.push_back({Value(TypeId::INTEGER, 2)});
  rows.push_back({Value(TypeId::INTEGER, 3)});
  rows.push_back({ValueFactory::GetNullValueByType(TypeId::INTEGER)});
  auto left = MakeValues(left_schema, rows);
  auto key = std::make_shared<ColumnValueExpression>(0, 0, left_schema->GetColumn(0));
  auto inner = MakeValues(inner_schema, {});
  auto output = std::make_shared<Schema>(NestedLoopJoinPlanNode::InferJoinSchema(*left, *inner));
  auto make_plan = [&](JoinType type) -> AbstractPlanNodeRef {
    return std::make_shared<NestedIndexJoinPlanNode>(output, left, key, table->oid_, index->index_oid_, index->name_,
                                                     table->name_, inner_schema, type);
  };
  CheckBatches(make_plan(JoinType::INNER), expected);
  expected.push_back({"2", "integer_null", "varlen_null"});
  expected.push_back({"3", "integer_null", "varlen_null"});
  expected.push_back({"integer_null", "integer_null", "varlen_null"});
  CheckBatches(make_plan(JoinType::LEFT), expected);
  left = MakeValues(left_schema, {});
  CheckBatches(make_plan(JoinType::LEFT), {});
}

}
