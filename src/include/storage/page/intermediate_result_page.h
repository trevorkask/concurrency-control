#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/macros.h"
#include "storage/table/tuple.h"

namespace bustub {

/**
 * Page to hold the intermediate data for external merge sort and hash join.
 * Supports variable-length tuples.
 */
class IntermediateResultPage {
 public:
  void Init() {
    count_ = 0;
    free_end_ = sizeof(data_);
  }

  auto InsertTuple(const Tuple &tuple) -> bool {
    const auto length = tuple.GetLength();
    if (length + sizeof(Slot) > free_end_ - count_ * sizeof(Slot)) {
      return false;
    }
    free_end_ -= length;
    if (length != 0) {
      std::memcpy(data_ + free_end_, tuple.GetData(), length);
    }
    Slot slot{free_end_, length};
    std::memcpy(data_ + count_ * sizeof(Slot), &slot, sizeof(slot));
    ++count_;
    return true;
  }

  auto GetTuple(uint32_t index) const -> Tuple {
    BUSTUB_ASSERT(index < count_, "Intermediate tuple index out of range");
    Slot slot;
    std::memcpy(&slot, data_ + index * sizeof(Slot), sizeof(slot));
    return Tuple(RID{}, data_ + slot.offset_, slot.length_);
  }

  auto GetTupleCount() const -> uint32_t { return count_; }

 private:
  struct Slot {
    uint32_t offset_;
    uint32_t length_;
  };

  uint32_t count_;
  uint32_t free_end_;
  char data_[BUSTUB_PAGE_SIZE - 2 * sizeof(uint32_t)];
};

static_assert(sizeof(IntermediateResultPage) == BUSTUB_PAGE_SIZE);

}  // namespace bustub
