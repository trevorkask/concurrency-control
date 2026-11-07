#include <memory>
#include <string>
#include <vector>

#include "common/bustub_instance.h"
#include "execution/executors/index_scan_executor.h"
#include "execution/expressions/column_value_expression.h"
#include "execution/expressions/comparison_expression.h"
#include "execution/expressions/constant_value_expression.h"
#include "execution/expressions/logic_expression.h"
#include "execution/plans/seq_scan_plan.h"
#include "gtest/gtest.h"
#include "optimizer/optimizer.h"
#include "type/value_factory.h"

namespace bustub {

TEST(IndexScanExecutorTest, KeySizesAndBatchReset) {
  for (int width : {1, 2, 3, 5, 9, 16}) {
    SCOPED_TRACE(width);
    BusTubInstance db;
    StringVectorWriter writer;
    std::string columns;
    std::string definition;
    for (int i = 0; i < width; ++i) {
      auto name = "v" + std::to_string(i);
      columns += (i == 0 ? "" : ", ") + name;
      definition += (i == 0 ? "" : ", ") + name + " int";
    }
    ASSERT_TRUE(db.ExecuteSql("create table t(" + definition + ");", writer));
    ASSERT_TRUE(db.ExecuteSql("create index idx on t(" + columns + ");", writer));
    std::string insert = "insert into t values ";
    std::vector<std::vector<std::string>> expected;
    for (int row = 37; row >= -37; --row) {
      insert += (row == 37 ? "(" : ", (");
      std::vector<std::string> values;
      for (int col = 0; col < width; ++col) {
        auto value = std::to_string(col == width - 1 ? row : 7);
        insert += (col == 0 ? "" : ", ") + value;
        values.push_back(value);
      }
      insert += ")";
      expected.insert(expected.begin(), values);
    }
    ASSERT_TRUE(db.ExecuteSql(insert + ";", writer));
    ASSERT_TRUE(db.ExecuteSql("select * from t order by " + columns + ";", writer));
    EXPECT_EQ(writer.values_, expected);
    std::string predicate;
    for (int i = 0; i < width; ++i) {
      predicate +=
          (i == 0 ? "" : " and ") + std::string("v") + std::to_string(i) + " = " + (i == width - 1 ? "0" : "7");
    }
    ASSERT_TRUE(db.ExecuteSql("select * from t where " + predicate + ";", writer));
    EXPECT_EQ(writer.values_, (std::vector<std::vector<std::string>>{expected[37]}));

    auto table = db.catalog_->GetTable("t");
    auto index = db.catalog_->GetIndex("idx", "t");
    auto schema = std::make_shared<Schema>(table->schema_);
    IndexScanPlanNode plan(schema, table->oid_, index->index_oid_);
    if (width > 1) {
      plan.lookup_keys_ = {{std::make_shared<ConstantValueExpression>(ValueFactory::GetIntegerValue(7))}};
    }
    ExecutorContext context(nullptr, db.catalog_.get(), db.buffer_pool_manager_.get(), db.txn_manager_.get(),
                            db.lock_manager_.get(), false);
    IndexScanExecutor scan(&context, &plan);
    std::vector<Tuple> tuples;
    std::vector<RID> rids;
    for (size_t batch_size : {1, 7, 20, 100}) {
      scan.Init();
      ASSERT_TRUE(scan.Next(&tuples, &rids, batch_size));
      scan.Init();
      int expected_value = -37;
      while (scan.Next(&tuples, &rids, batch_size)) {
        ASSERT_LE(tuples.size(), batch_size);
        ASSERT_EQ(tuples.size(), rids.size());
        for (size_t i = 0; i < tuples.size(); ++i) {
          EXPECT_EQ(tuples[i].GetValue(schema.get(), width - 1).GetAs<int>(), expected_value++);
          EXPECT_EQ(tuples[i].GetRid(), rids[i]);
        }
      }
      EXPECT_EQ(expected_value, 38);
      EXPECT_TRUE(tuples.empty());
      EXPECT_TRUE(rids.empty());
      EXPECT_FALSE(scan.Next(&tuples, &rids, batch_size));
    }
    scan.Init();
    ASSERT_TRUE(scan.Next(&tuples, &rids, 1));
    table->table_->UpdateTupleMeta(TupleMeta{0, true}, rids[0]);
    scan.Init();
    ASSERT_TRUE(scan.Next(&tuples, &rids, 1));
    EXPECT_EQ(tuples[0].GetValue(schema.get(), width - 1).GetAs<int>(), -36);
  }
}

TEST(IndexScanExecutorTest, LongestPrefixAndFallback) {
  BusTubInstance db;
  NoopWriter writer;
  ASSERT_TRUE(db.ExecuteSql("create table t(a int, b int, c int);", writer));
  ASSERT_TRUE(db.ExecuteSql("create index ta on t(a);", writer));
  ASSERT_TRUE(db.ExecuteSql("create index tab on t(a, b);", writer));
  ASSERT_TRUE(db.ExecuteSql("create index tabc on t(a, b, c);", writer));
  auto table = db.catalog_->GetTable("t");
  auto schema = std::make_shared<Schema>(table->schema_);
  auto equals = [&schema](uint32_t column) -> AbstractExpressionRef {
    return std::make_shared<ComparisonExpression>(
        std::make_shared<ConstantValueExpression>(ValueFactory::GetIntegerValue(1)),
        std::make_shared<ColumnValueExpression>(0, column, schema->GetColumn(column)), ComparisonType::Equal);
  };
  Optimizer optimizer(*db.catalog_, true);
  auto predicate = std::make_shared<LogicExpression>(
      equals(2), std::make_shared<LogicExpression>(equals(0), equals(1), LogicType::And), LogicType::And);
  auto optimized = optimizer.Optimize(std::make_shared<SeqScanPlanNode>(schema, table->oid_, "t", predicate));
  const auto *scan = dynamic_cast<const IndexScanPlanNode *>(optimized.get());
  ASSERT_NE(scan, nullptr);
  EXPECT_EQ(scan->GetIndexOid(), db.catalog_->GetIndex("tabc", "t")->index_oid_);
  ASSERT_EQ(scan->lookup_keys_.size(), 1);
  EXPECT_EQ(scan->lookup_keys_[0].size(), 3);

  optimized = optimizer.Optimize(std::make_shared<SeqScanPlanNode>(schema, table->oid_, "t", equals(1)));
  EXPECT_EQ(optimized->GetType(), PlanType::SeqScan);
  auto mixed = std::make_shared<LogicExpression>(equals(0), equals(1), LogicType::Or);
  optimized = optimizer.Optimize(std::make_shared<SeqScanPlanNode>(schema, table->oid_, "t", mixed));
  EXPECT_EQ(optimized->GetType(), PlanType::SeqScan);
}

TEST(IndexScanExecutorTest, IndexedWritesAcrossBatches) {
  BusTubInstance db;
  StringVectorWriter writer;
  ASSERT_TRUE(db.ExecuteSql("create table t(a int, b int);", writer));
  ASSERT_TRUE(db.ExecuteSql("create index tab on t(a, b);", writer));
  std::string insert = "insert into t values (1, 0)";
  for (int i = 1; i < 75; ++i) {
    insert += ", (1, " + std::to_string(i) + ")";
  }
  ASSERT_TRUE(db.ExecuteSql(insert + ";", writer));
  ASSERT_TRUE(db.ExecuteSql("update t set b = b + 1000 where a = 1;", writer));
  EXPECT_EQ(writer.values_, (std::vector<std::vector<std::string>>{{"75"}}));
  ASSERT_TRUE(db.ExecuteSql("select * from t where a = 1 or (a = 1 and b = 1000);", writer));
  ASSERT_EQ(writer.values_.size(), 75);
  for (int i = 0; i < 75; ++i) {
    EXPECT_EQ(writer.values_[i], (std::vector<std::string>{"1", std::to_string(1000 + i)}));
  }
  ASSERT_TRUE(db.ExecuteSql("delete from t where a = 1 or a = 1;", writer));
  EXPECT_EQ(writer.values_, (std::vector<std::vector<std::string>>{{"75"}}));
  ASSERT_TRUE(db.ExecuteSql("select * from t where a = 1;", writer));
  EXPECT_TRUE(writer.values_.empty());
}

}
