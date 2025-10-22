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

#include "velox/experimental/stateful/sink/Bucket.h"
#include "velox/experimental/stateful/sink/BucketAssigner.h"
#include "velox/experimental/stateful/sink/BucketLifeCycleListener.h"
#include "velox/experimental/stateful/state/State.h"

namespace facebook::velox::stateful {

/// This class is related to Buckets in Flink.
class Buckets {
 public:
  Buckets(
      std::filesystem::path& basePath,
      std::unique_ptr<BucketAssigner> bucketAssigner,
      // std::unique_ptr<BucketFactory> bucketFactory,
      std::shared_ptr<BucketWriter> bucketWriter,
      std::shared_ptr<RollingPolicy> rollingPolicy,
      int subtaskIndex,
      OutputFileConfig& outputFileConfig);

  void initializeState(
      std::shared_ptr<ListState<int, int, std::byte[]>>& bucketStates,
      std::shared_ptr<ListState<int, int, long>>& partCounterState);

  void commitUpToCheckpoint(long checkpointId);

  void snapshotState(
      long checkpointId,
      std::shared_ptr<ListState<int, int, std::byte[]>>& bucketStatesContainer,
      std::shared_ptr<ListState<int, int, long>>& partCounterStateContainer);

  void snapshotActiveBuckets(
      long checkpointId,
      std::shared_ptr<ListState<int, int, std::byte[]>>& bucketStatesContainer);

  std::shared_ptr<Bucket> onElement(
      RowVectorPtr& value,
      long currentProcessingTime,
      long elementTimestamp,
      long currentWatermark);

  void onProcessingTime(long timestamp);

  void closePartFileForBucket(BucketID& bucketID);

  void close();

  void setBucketLifeCycleListener(BucketLifeCycleListener* bucketLifeCycleListener);

  class BucketerContext : public BucketAssigner::Context {
   public:
    BucketerContext() {
      elementTimestamp_ = LONG_MIN;
      currentWatermark_ = LONG_MIN;
      currentProcessingTime_ = LONG_MIN;
    }

    void update(long elementTimestamp, long watermark, long processingTime) {
      elementTimestamp_ = elementTimestamp;
      currentWatermark_ = watermark;
      currentProcessingTime_ = processingTime;
    }

    long currentProcessingTime() override {
        return currentProcessingTime_;
    }

    long currentWatermark() override {
        return currentWatermark_;
    }

    long timestamp() {
        return elementTimestamp_;
    }

   private:
    long elementTimestamp_;
    long currentWatermark_;
    long currentProcessingTime_;
  };

 private:
  std::shared_ptr<Bucket> getOrCreateBucketForBucketId(const BucketID& bucketId);
  void notifyBucketCreate(Bucket* bucket);
  void notifyBucketInactive(Bucket* bucket);
  std::filesystem::path assembleBucketPath(const BucketID& bucketId);

  std::filesystem::path basePath_;

  // std::unique_ptr<BucketFactory> bucketFactory_;

  std::unique_ptr<BucketAssigner> bucketAssigner_;

  std::shared_ptr<BucketWriter> bucketWriter_;

  std::shared_ptr<RollingPolicy> rollingPolicy_;

  int subtaskIndex_;

  BucketerContext bucketerContext_;

  std::map<BucketID, std::shared_ptr<Bucket>> activeBuckets_;

  long maxPartCounter_;

  OutputFileConfig outputFileConfig_;

  BucketLifeCycleListener* bucketLifeCycleListener_;
  // FileLifeCycleListener* fileLifeCycleListener;
};

} // namespace facebook::velox::stateful
