//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// txn_timestamp_test.cpp
//
// Identification: test/txn/txn_timestamp_test.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include <chrono>  // NOLINT
#include <cstdio>
#include <exception>
#include <functional>
#include <future>  // NOLINT
#include <memory>
#include <stdexcept>
#include <thread>  // NOLINT

#include "common/bustub_instance.h"
#include "concurrency/transaction.h"
#include "concurrency/transaction_manager.h"
#include "concurrency/watermark.h"
#include "fmt/core.h"
#include "gtest/gtest.h"

namespace bustub {

TEST(TxnTsTest, TimestampAllocation) {
  TransactionManager manager;
  auto first = manager.Begin();
  auto second = manager.Begin();
  EXPECT_EQ(first->GetReadTs(), 0);
  EXPECT_EQ(second->GetReadTs(), 0);
  ASSERT_TRUE(manager.Commit(second));
  EXPECT_EQ(second->GetCommitTs(), 1);
  EXPECT_EQ(second->GetTransactionState(), TransactionState::COMMITTED);
  auto third = manager.Begin();
  EXPECT_EQ(third->GetReadTs(), 1);
  ASSERT_TRUE(manager.Commit(first));
  EXPECT_EQ(first->GetCommitTs(), 2);
  EXPECT_EQ(third->GetReadTs(), 1);
  manager.Abort(third);
  EXPECT_EQ(third->GetTransactionState(), TransactionState::ABORTED);
  EXPECT_THROW(manager.Commit(third), Exception);
  EXPECT_THROW(manager.Commit(second), Exception);
  auto fourth = manager.Begin(IsolationLevel::SERIALIZABLE);
  EXPECT_EQ(fourth->GetReadTs(), 2);
  ASSERT_TRUE(manager.Commit(fourth));
  EXPECT_EQ(fourth->GetCommitTs(), 3);
}

TEST(TxnTsTest, WatermarkSharedReadsAndGaps) {
  Watermark watermark(5);
  EXPECT_EQ(watermark.GetWatermark(), 5);
  EXPECT_THROW(watermark.AddTxn(4), Exception);
  watermark.AddTxn(5);
  watermark.AddTxn(5);
  watermark.AddTxn(1000000000);
  watermark.UpdateCommitTs(1000000000);
  watermark.RemoveTxn(5);
  EXPECT_EQ(watermark.GetWatermark(), 5);
  watermark.RemoveTxn(5);
  EXPECT_EQ(watermark.GetWatermark(), 1000000000);
  watermark.UpdateCommitTs(1000000001);
  watermark.RemoveTxn(1000000000);
  EXPECT_EQ(watermark.GetWatermark(), 1000000001);
  watermark.AddTxn(1000000001);
  EXPECT_EQ(watermark.GetWatermark(), 1000000001);
  watermark.RemoveTxn(1000000001);
  EXPECT_THROW(watermark.RemoveTxn(5), Exception);
}

TEST(TxnTsTest, DISABLED_WatermarkPerformance) {  // NOLINT
  const int txn_n = 1000000;
  {
    auto watermark = Watermark(0);
    for (int i = 0; i < txn_n; i++) {
      watermark.AddTxn(i);
      ASSERT_EQ(watermark.GetWatermark(), 0);
    }
    for (int i = 0; i < txn_n; i++) {
      watermark.UpdateCommitTs(i + 1);
      watermark.RemoveTxn(i);
      ASSERT_EQ(watermark.GetWatermark(), i + 1);
    }
  }
  {
    auto watermark = Watermark(0);
    for (int i = 0; i < txn_n; i++) {
      watermark.AddTxn(i);
      ASSERT_EQ(watermark.GetWatermark(), 0);
    }
    for (int i = 0; i < txn_n; i++) {
      watermark.UpdateCommitTs(i + 1);
      watermark.RemoveTxn(txn_n - i - 1);
      if (i == txn_n - 1) {
        ASSERT_EQ(watermark.GetWatermark(), txn_n);
      } else {
        ASSERT_EQ(watermark.GetWatermark(), 0);
      }
    }
  }
}

TEST(TxnTsTest, DISABLED_TimestampTracking) {  // NOLINT
  auto bustub = std::make_unique<BusTubInstance>();

  auto txn0 = bustub->txn_manager_->Begin();
  ASSERT_EQ(txn0->GetReadTs(), 0);
  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 0);

  {
    auto txn_store_1 = bustub->txn_manager_->Begin();
    ASSERT_EQ(txn_store_1->GetReadTs(), 0);
    bustub->txn_manager_->Commit(txn_store_1);
    ASSERT_EQ(txn_store_1->GetCommitTs(), 1);
  }

  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 0);

  auto txn1 = bustub->txn_manager_->Begin();
  ASSERT_EQ(txn1->GetReadTs(), 1);

  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 0);

  {
    auto txn_store_2 = bustub->txn_manager_->Begin();
    ASSERT_EQ(txn_store_2->GetReadTs(), 1);
    bustub->txn_manager_->Commit(txn_store_2);
    ASSERT_EQ(txn_store_2->GetCommitTs(), 2);
  }

  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 0);

  auto txn2 = bustub->txn_manager_->Begin();
  ASSERT_EQ(txn2->GetReadTs(), 2);

  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 0);

  bustub->txn_manager_->Abort(txn0);
  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 1);

  {
    auto txn_store_3 = bustub->txn_manager_->Begin();
    ASSERT_EQ(txn_store_3->GetReadTs(), 2);
    bustub->txn_manager_->Commit(txn_store_3);
    ASSERT_EQ(txn_store_3->GetCommitTs(), 3);
  }

  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 1);

  auto txn3 = bustub->txn_manager_->Begin();
  ASSERT_EQ(txn3->GetReadTs(), 3);

  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 1);

  bustub->txn_manager_->Abort(txn1);
  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 2);
  bustub->txn_manager_->Abort(txn2);
  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 3);

  {
    auto txn_store_4 = bustub->txn_manager_->Begin();
    ASSERT_EQ(txn_store_4->GetReadTs(), 3);
    bustub->txn_manager_->Commit(txn_store_4);
    ASSERT_EQ(txn_store_4->GetCommitTs(), 4);
  }

  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 3);

  auto txn4 = bustub->txn_manager_->Begin();
  ASSERT_EQ(txn4->GetReadTs(), 4);

  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 3);
  bustub->txn_manager_->Abort(txn3);
  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 4);
  bustub->txn_manager_->Abort(txn4);
  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 4);

  {
    auto txn_store_5 = bustub->txn_manager_->Begin();
    ASSERT_EQ(txn_store_5->GetTransactionState(), TransactionState::RUNNING);
    ASSERT_EQ(txn_store_5->GetReadTs(), 4);
    bustub->txn_manager_->Commit(txn_store_5);
    ASSERT_EQ(txn_store_5->GetTransactionState(), TransactionState::COMMITTED);
  }

  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 5);

  auto txn5 = bustub->txn_manager_->Begin();
  ASSERT_EQ(txn5->GetTransactionState(), TransactionState::RUNNING);
  ASSERT_EQ(txn5->GetReadTs(), 5);
  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 5);
  bustub->txn_manager_->Abort(txn5);
  ASSERT_EQ(txn5->GetTransactionState(), TransactionState::ABORTED);
  ASSERT_EQ(bustub->txn_manager_->GetWatermark(), 5);
}

// NOLINTEND(bugprone-unchecked-optional-access))

}  // namespace bustub
