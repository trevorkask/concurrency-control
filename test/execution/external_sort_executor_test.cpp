#include <algorithm>
#include <memory>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "catalog/catalog.h"
#include "execution/executor_factory.h"
#include "execution/executors/external_merge_sort_executor.h"
#include "execution/executors/limit_executor.h"
#include "execution/expressions/column_value_expression.h"
#include "execution/expressions/constant_value_expression.h"
#include "execution/plans/values_plan.h"
#include "gtest/gtest.h"
#include "storage/disk/disk_manager_memory.h"
#include "type/value_factory.h"

namespace bustub {

class SortTestDiskManager : public DiskManagerUnlimitedMemory {
 public:
  void DeletePage(page_id_t page_id) override {
    EXPECT_TRUE(deleted_.insert(page_id).second);
    DiskManagerUnlimitedMemory::DeletePage(page_id);
  }

  std::unordered_set<page_id_t> deleted_;
};

class ExternalSortExecutorTest : public ::testing::Test {
 protected:
  ExternalSortExecutorTest()
      : bpm_(3, &disk_),
        catalog_(&bpm_, nullptr, nullptr),
        context_(nullptr, &catalog_, &bpm_, nullptr, nullptr, false) {}

  auto MakeSort(const std::vector<std::vector<Value>> &rows, const std::vector<OrderBy> &order_bys)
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
    return std::make_shared<SortPlanNode>(schema_, child, order_bys);
  }

  auto Order(uint32_t column, OrderByType direction = OrderByType::ASC,
             OrderByNullType nulls = OrderByNullType::DEFAULT) -> OrderBy {
    return {direction, nulls, std::make_shared<ColumnValueExpression>(0, column, schema_->GetColumn(column))};
  }

  void CheckDeleted(page_id_t first) {
    auto end = bpm_.NewPage();
    for (auto page = first; page < end; ++page) {
      EXPECT_EQ(disk_.deleted_.count(page), 1);
      EXPECT_FALSE(bpm_.GetPinCount(page).has_value());
    }
  }

  void CheckPlan(const AbstractPlanNodeRef &plan, const std::vector<std::vector<Value>> &expected) {
    for (size_t batch_size : {1, 7, 20, 100}) {
      SCOPED_TRACE(batch_size);
      auto first_page = bpm_.NewPage() + 1;
      auto executor = ExecutorFactory::CreateExecutor(&context_, plan);
      std::vector<Tuple> tuples;
      std::vector<RID> rids;
      executor->Init();
      executor->Next(&tuples, &rids, 1);
      executor->Init();
      EXPECT_FALSE(executor->Next(&tuples, &rids, 0));
      EXPECT_TRUE(tuples.empty());
      EXPECT_TRUE(rids.empty());
      size_t offset = 0;
      while (executor->Next(&tuples, &rids, batch_size)) {
        ASSERT_FALSE(tuples.empty());
        ASSERT_LE(tuples.size(), batch_size);
        ASSERT_EQ(tuples.size(), rids.size());
        for (const auto &tuple : tuples) {
          ASSERT_LT(offset, expected.size());
          for (uint32_t i = 0; i < schema_->GetColumnCount(); ++i) {
            EXPECT_EQ(tuple.GetValue(schema_.get(), i).ToString(), expected[offset][i].ToString());
          }
          ++offset;
        }
      }
      EXPECT_EQ(offset, expected.size());
      EXPECT_TRUE(tuples.empty());
      EXPECT_TRUE(rids.empty());
      EXPECT_FALSE(executor->Next(&tuples, &rids, batch_size));
      if (plan->GetType() == PlanType::Sort) {
        CheckDeleted(first_page);
      }
      executor.reset();
      if (plan->GetType() != PlanType::Sort) {
        CheckDeleted(first_page);
      }
    }
  }

  SortTestDiskManager disk_;
  BufferPoolManager bpm_;
  Catalog catalog_;
  ExecutorContext context_;
  SchemaRef schema_ = std::make_shared<Schema>(
      std::vector<Column>{{"k", TypeId::INTEGER}, {"id", TypeId::INTEGER}, {"text", TypeId::VARCHAR, 10000}});
};

TEST_F(ExternalSortExecutorTest, MultiPassVariableLengthRuns) {
  std::vector<std::vector<Value>> rows;
  auto row = [](int id) -> std::vector<Value> {
    return {Value(TypeId::INTEGER, id % 5), Value(TypeId::INTEGER, id),
            ValueFactory::GetVarcharValue(std::string(1700 + id % 7 * 13, 'a' + id % 26))};
  };
  for (int i = 0; i < 241; ++i) {
    rows.push_back(row(i * 37 % 241));
  }
  std::vector<std::vector<Value>> expected;
  for (int key = 0; key < 5; ++key) {
    for (int id = 240; id >= 0; --id) {
      if (id % 5 == key) {
        expected.push_back(row(id));
      }
    }
  }
  auto plan = MakeSort(rows, {Order(0), Order(1, OrderByType::DESC)});
  CheckPlan(plan, expected);
  EXPECT_GT(disk_.GetNumWrites(), 0);
  expected.resize(13);
  CheckPlan(std::make_shared<LimitPlanNode>(schema_, plan, 13), expected);
}

TEST_F(ExternalSortExecutorTest, NullOrderingAndLimitBounds) {
  auto null = ValueFactory::GetNullValueByType(TypeId::INTEGER);
  std::vector<Value> keys{null, Value(TypeId::INTEGER, 2), Value(TypeId::INTEGER, -1), null, Value(TypeId::INTEGER, 0)};
  std::vector<std::vector<Value>> rows;
  for (size_t i = 0; i < keys.size(); ++i) {
    rows.push_back({keys[i], Value(TypeId::INTEGER, static_cast<int>(i)), ValueFactory::GetVarcharValue("row")});
  }
  for (auto direction : {OrderByType::DEFAULT, OrderByType::ASC, OrderByType::DESC}) {
    for (auto null_order : {OrderByNullType::DEFAULT, OrderByNullType::NULLS_FIRST, OrderByNullType::NULLS_LAST}) {
      std::vector<size_t> ids =
          direction == OrderByType::DESC ? std::vector<size_t>{1, 4, 2} : std::vector<size_t>{2, 4, 1};
      if (null_order == OrderByNullType::NULLS_FIRST ||
          (null_order == OrderByNullType::DEFAULT && direction != OrderByType::DESC)) {
        ids.insert(ids.begin(), {0, 3});
      } else {
        ids.insert(ids.end(), {0, 3});
      }
      std::vector<std::vector<Value>> expected;
      for (auto id : ids) {
        expected.push_back(rows[id]);
      }
      auto plan = MakeSort(rows, {Order(0, direction, null_order), Order(1)});
      CheckPlan(plan, expected);
      for (size_t limit : {0, 1, 3, 5, 8}) {
        auto limited = expected;
        limited.resize(std::min(limit, limited.size()));
        CheckPlan(std::make_shared<LimitPlanNode>(schema_, plan, limit), limited);
      }
    }
  }
  CheckPlan(MakeSort({}, {Order(0)}), {});
  CheckPlan(MakeSort({rows[0]}, {Order(0)}), {rows[0]});
}

TEST_F(ExternalSortExecutorTest, CleanupOnDestructionAndFailure) {
  std::vector<std::vector<Value>> rows;
  for (int i = 0; i < 51; ++i) {
    rows.push_back(
        {Value(TypeId::INTEGER, i), Value(TypeId::INTEGER, i), ValueFactory::GetVarcharValue(std::string(2000, 'x'))});
  }
  auto first_page = bpm_.NewPage() + 1;
  {
    auto plan = MakeSort(rows, {Order(0, OrderByType::DESC)});
    auto executor = ExecutorFactory::CreateExecutor(&context_, plan);
    executor->Init();
    std::vector<Tuple> tuples;
    std::vector<RID> rids;
    ASSERT_TRUE(executor->Next(&tuples, &rids, 1));
  }
  CheckDeleted(first_page);
  rows.push_back({Value(TypeId::INTEGER, 1), Value(TypeId::INTEGER, 1),
                  ValueFactory::GetVarcharValue(std::string(BUSTUB_PAGE_SIZE, 'x'))});
  first_page = bpm_.NewPage() + 1;
  auto plan = MakeSort(rows, {Order(0)});
  auto executor = ExecutorFactory::CreateExecutor(&context_, plan);
  EXPECT_THROW(executor->Init(), ExecutionException);
  CheckDeleted(first_page);
}

TEST_F(ExternalSortExecutorTest, RunIteratorSkipsEmptyPages) {
  MergeSortRun empty({}, &bpm_);
  EXPECT_EQ(empty.Begin(), empty.End());
  std::vector<page_id_t> pages;
  for (int i = 0; i < 5; ++i) {
    auto page_id = bpm_.NewPage();
    pages.push_back(page_id);
    auto guard = bpm_.WritePage(page_id);
    auto *page = guard.AsMut<IntermediateResultPage>();
    page->Init();
    if (i % 2 == 1) {
      ASSERT_TRUE(page->InsertTuple(
          Tuple({Value(TypeId::INTEGER, i), Value(TypeId::INTEGER, i), ValueFactory::GetVarcharValue("value")},
                schema_.get())));
    }
  }
  MergeSortRun run(pages, &bpm_);
  auto iterator = run.Begin();
  ASSERT_NE(iterator, run.End());
  EXPECT_EQ((*iterator).GetValue(schema_.get(), 0).GetAs<int>(), 1);
  auto copy = iterator;
  ++iterator;
  EXPECT_NE(copy, iterator);
  EXPECT_EQ((*copy).GetValue(schema_.get(), 0).GetAs<int>(), 1);
  EXPECT_EQ((*iterator).GetValue(schema_.get(), 0).GetAs<int>(), 3);
  ++iterator;
  EXPECT_EQ(iterator, run.End());
  ++iterator;
  EXPECT_EQ(iterator, run.End());
  for (auto page : pages) {
    ASSERT_TRUE(bpm_.DeletePage(page));
  }
}

class CountingLimitInput : public AbstractExecutor {
 public:
  CountingLimitInput() : AbstractExecutor(nullptr), schema_({Column("v", TypeId::INTEGER)}) {}

  void Init() override {
    cursor_ = 0;
    next_calls_ = 0;
  }

  auto GetOutputSchema() const -> const Schema & override { return schema_; }

  auto Next(std::vector<Tuple> *tuples, std::vector<RID> *rids, size_t batch_size) -> bool override {
    ++next_calls_;
    tuples->clear();
    rids->clear();
    while (tuples->size() < batch_size && cursor_ < 10) {
      tuples->emplace_back(std::vector<Value>{Value(TypeId::INTEGER, static_cast<int>(cursor_))}, &schema_);
      rids->emplace_back(7, cursor_++);
    }
    return !tuples->empty();
  }

  size_t next_calls_{0};
  uint32_t cursor_{0};
  Schema schema_;
};

TEST(LimitExecutorTest, StopsReadingAndPreservesRids) {
  auto input = std::make_unique<CountingLimitInput>();
  auto *counter = input.get();
  auto schema = std::make_shared<Schema>(input->GetOutputSchema());
  auto child = std::make_shared<ValuesPlanNode>(schema, std::vector<std::vector<AbstractExpressionRef>>{});
  LimitPlanNode plan(schema, child, 5);
  LimitExecutor executor(nullptr, &plan, std::move(input));
  executor.Init();
  std::vector<Tuple> tuples;
  std::vector<RID> rids;
  ASSERT_TRUE(executor.Next(&tuples, &rids, 3));
  EXPECT_EQ(rids, (std::vector<RID>{{7, 0}, {7, 1}, {7, 2}}));
  ASSERT_TRUE(executor.Next(&tuples, &rids, 3));
  EXPECT_EQ(rids, (std::vector<RID>{{7, 3}, {7, 4}}));
  EXPECT_FALSE(executor.Next(&tuples, &rids, 3));
  EXPECT_TRUE(tuples.empty());
  EXPECT_TRUE(rids.empty());
  EXPECT_EQ(counter->cursor_, 5);
  EXPECT_EQ(counter->next_calls_, 2);
  executor.Init();
  ASSERT_TRUE(executor.Next(&tuples, &rids, 10));
  EXPECT_EQ(rids.front(), RID(7, 0));
  EXPECT_EQ(rids.back(), RID(7, 4));
  plan.limit_ = 0;
  executor.Init();
  EXPECT_FALSE(executor.Next(&tuples, &rids, 10));
  EXPECT_EQ(counter->next_calls_, 0);
}

}
