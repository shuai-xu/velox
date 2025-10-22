/*
 * Copyright (c) Facebook, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#pragma once

#include "velox/experimental/stateful/sink/BucketID.h"
#include <memory>
#include <vector>

namespace facebook::velox::stateful {

/// This class is related to PartitionCommitPredicate in Flink.
class PartitionCommitPredicate {
 public:
  class PredicateContext {
   public:
    PredicateContext(
        const std::string& partition,
        long createProcTime,
        long currentProcTime,
        long currentWatermark)
        : partition_(partition),
          createProcTime_(createProcTime),
          currentProcTime_(currentProcTime),
          currentWatermark_(currentWatermark) {
    }

    virtual const std::string partition() const {
      return partition_;
    }

    virtual long createProcTime() {
      return createProcTime_;
    }

    virtual long currentProcTime() {
      return currentProcTime_;
    }

    virtual long currentWatermark() {
      return currentWatermark_;
    }

   private:
    const std::string partition_;
    long createProcTime_;
    long currentProcTime_;
    long currentWatermark_;
  };

  virtual bool isPartitionCommittable(PredicateContext& predicateContext) = 0;

  static PredicateContext createPredicateContext(
      const std::string& partition,
      long createProcTime,
      long currentProcTime,
      long currentWatermark) {
    PredicateContext context =
        PredicateContext(partition, createProcTime, currentProcTime, currentWatermark);
    return context;
  }

  static std::unique_ptr<PartitionCommitPredicate> createPartitionTimeCommitPredicate(
      long partitionCommitDelay,
      const std::string& partitionTimeExtractKind,
      const std::string& partitionTimeExtractorPattern,
      const std::string& partitionTimeExtractorFormatter,
      const std::vector<std::string>& partitionKeys);

  static std::unique_ptr<PartitionCommitPredicate> createProcTimeCommitPredicate(
      long partitionCommitDelay);

  static std::unique_ptr<PartitionCommitPredicate> create(
      const std::string& partitionCommitTrigger,
      long partitionCommitDelay,
      const std::string& partitionTimeExtractKind,
      const std::string& partitionTimeExtractorPattern,
      const std::string& partitionTimeExtractorFormatter,
      const std::vector<std::string>& partitionKeys);
};

class ProcTimeCommitPredicate : public PartitionCommitPredicate {
 public:
  ProcTimeCommitPredicate(long partitionCommitDelay)
      : commitDelay_(partitionCommitDelay) {
  }

  bool isPartitionCommittable(PredicateContext& predicateContext) override {
      long currentProcTime = predicateContext.currentProcTime();
      return commitDelay_ == 0
          || currentProcTime > predicateContext.createProcTime() + commitDelay_;
  }

 private:
  long commitDelay_;
};

class PartitionTimeCommitPredicate : public PartitionCommitPredicate {
 public:
  PartitionTimeCommitPredicate(
      long partitionCommitDelay,
      const std::string& partitionTimeExtractKind,
      const std::string& partitionTimeExtractorPattern,
      const std::string& partitionTimeExtractorFormatter,
      const std::vector<std::string>& partitionKeys)
      : partitionKeys_(partitionKeys) {}

  bool isPartitionCommittable(PredicateContext& predicateContext) {
    // TODO: implement it.
    return false;
  }
 private:
  const std::vector<std::string> partitionKeys_;
};
} // namespace facebook::velox::stateful
