#include <memory>
#include <string>
#include <vector>

#include "common/bustub_instance.h"
#include "execution/executors/seq_scan_executor.h"
#include "execution/expressions/column_value_expression.h"
#include "execution/expressions/comparison_expression.h"
#include "execution/expressions/constant_value_expression.h"
#include "gtest/gtest.h"
#include "type/value_factory.h"

namespace bustub {

TEST(TableAccessExecutorTest, BatchesAndScanReset) {
  BusTubInstance db;
  StringVectorWriter writer;
  ASSERT_TRUE(db.ExecuteSql("create table t(v int);", writer));
  std::string sql = "insert into t values (NULL)";
  for (int i = 0; i < 65; ++i) {
    sql += ", (" + std::to_string(i) + ")";
  }
  ASSERT_TRUE(db.ExecuteSql(sql + ";", writer));
  ASSERT_EQ(writer.values_, (std::vector<std::vector<std::string>>{{"66"}}));
  ASSERT_TRUE(db.ExecuteSql("update t set v = v + 100 where v >= 0;", writer));
  ASSERT_EQ(writer.values_, (std::vector<std::vector<std::string>>{{"65"}}));
  ASSERT_TRUE(db.ExecuteSql("delete from t where v < 110;", writer));
  ASSERT_EQ(writer.values_, (std::vector<std::vector<std::string>>{{"10"}}));

  auto table = db.catalog_->GetTable("t");
  auto schema = std::make_shared<Schema>(table->schema_);
  auto predicate = std::make_shared<ComparisonExpression>(
      std::make_shared<ColumnValueExpression>(0, 0, schema->GetColumn(0)),
      std::make_shared<ConstantValueExpression>(ValueFactory::GetIntegerValue(110)),
      ComparisonType::GreaterThanOrEqual);
  SeqScanPlanNode plan(schema, table->oid_, table->name_, predicate);
  ExecutorContext context(nullptr, db.catalog_.get(), db.buffer_pool_manager_.get(), db.txn_manager_.get(),
                          db.lock_manager_.get(), false);
  SeqScanExecutor scan(&context, &plan);
  std::vector<Tuple> tuples;
  std::vector<RID> rids;
  for (size_t batch_size : {1, 7, 20, 100}) {
    scan.Init();
    int expected = 110;
    while (scan.Next(&tuples, &rids, batch_size)) {
      ASSERT_LE(tuples.size(), batch_size);
      ASSERT_EQ(tuples.size(), rids.size());
      for (size_t i = 0; i < tuples.size(); ++i) {
        EXPECT_EQ(tuples[i].GetValue(schema.get(), 0).GetAs<int>(), expected++);
        EXPECT_EQ(tuples[i].GetRid(), rids[i]);
        EXPECT_FALSE(table->table_->GetTupleMeta(rids[i]).is_deleted_);
      }
    }
    EXPECT_EQ(expected, 165);
    EXPECT_TRUE(tuples.empty());
    EXPECT_TRUE(rids.empty());
    EXPECT_FALSE(scan.Next(&tuples, &rids, batch_size));
  }

  ASSERT_TRUE(db.ExecuteSql("insert into t select * from t;", writer));
  ASSERT_EQ(writer.values_, (std::vector<std::vector<std::string>>{{"56"}}));
  ASSERT_TRUE(db.ExecuteSql("delete from t;", writer));
  ASSERT_EQ(writer.values_, (std::vector<std::vector<std::string>>{{"112"}}));
  scan.Init();
  EXPECT_FALSE(scan.Next(&tuples, &rids, 7));
}

TEST(TableAccessExecutorTest, WritesMaintainIndexes) {
  BusTubInstance db;
  NoopWriter writer;
  ASSERT_TRUE(db.ExecuteSql("create table t(a int, b int);", writer));
  ASSERT_TRUE(db.ExecuteSql("create index ta on t(a);", writer));
  ASSERT_TRUE(db.ExecuteSql("create index tb on t(b);", writer));
  ASSERT_TRUE(db.ExecuteSql("insert into t values (1, 10), (2, 20), (3, 30);", writer));
  auto table = db.catalog_->GetTable("t");
  auto indexes = db.catalog_->GetTableIndexes("t");
  ASSERT_EQ(indexes.size(), 2);
  std::vector<RID> old_rids;
  for (const auto &index : indexes) {
    auto column = index->index_->GetKeyAttrs()[0];
    for (int i = 1; i <= 3; ++i) {
      Tuple key({ValueFactory::GetIntegerValue(column == 0 ? i : i * 10)}, &index->key_schema_);
      std::vector<RID> matches;
      index->index_->ScanKey(key, &matches, nullptr);
      ASSERT_EQ(matches.size(), 1);
      auto [meta, tuple] = table->table_->GetTuple(matches[0]);
      EXPECT_FALSE(meta.is_deleted_);
      EXPECT_EQ(tuple.GetValue(&table->schema_, 0).GetAs<int>(), i);
      old_rids.push_back(matches[0]);
    }
  }

  ASSERT_TRUE(db.ExecuteSql("update t set a = a + 100, b = b + 100;", writer));
  for (auto rid : old_rids) {
    EXPECT_TRUE(table->table_->GetTupleMeta(rid).is_deleted_);
  }
  for (const auto &index : indexes) {
    auto column = index->index_->GetKeyAttrs()[0];
    for (int i = 1; i <= 3; ++i) {
      int value = column == 0 ? i : i * 10;
      std::vector<RID> matches;
      index->index_->ScanKey(Tuple({ValueFactory::GetIntegerValue(value)}, &index->key_schema_), &matches, nullptr);
      EXPECT_TRUE(matches.empty());
      index->index_->ScanKey(Tuple({ValueFactory::GetIntegerValue(value + 100)}, &index->key_schema_), &matches,
                             nullptr);
      ASSERT_EQ(matches.size(), 1);
      auto [meta, tuple] = table->table_->GetTuple(matches[0]);
      EXPECT_FALSE(meta.is_deleted_);
      EXPECT_EQ(tuple.GetValue(&table->schema_, column).GetAs<int>(), value + 100);
    }
  }

  ASSERT_TRUE(db.ExecuteSql("delete from t;", writer));
  for (const auto &index : indexes) {
    auto column = index->index_->GetKeyAttrs()[0];
    for (int i = 1; i <= 3; ++i) {
      int value = (column == 0 ? i : i * 10) + 100;
      std::vector<RID> matches;
      index->index_->ScanKey(Tuple({ValueFactory::GetIntegerValue(value)}, &index->key_schema_), &matches, nullptr);
      EXPECT_TRUE(matches.empty());
    }
  }
}

}
