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
#include "velox/experimental/stateful/sink/Buckets.h"

namespace facebook::velox::stateful {

 Buckets::Buckets(
    std::filesystem::path& basePath,
    std::unique_ptr<BucketAssigner> bucketAssigner,
    // std::unique_ptr<BucketFactory> bucketFactory,
    std::shared_ptr<BucketWriter> bucketWriter,
    std::shared_ptr<RollingPolicy> rollingPolicy,
    int subtaskIndex,
    OutputFileConfig& outputFileConfig)
    : basePath_(basePath),
      bucketAssigner_(std::move(bucketAssigner)),
      // bucketFactory_(std::move(bucketFactory)),
      bucketWriter_(std::move(bucketWriter)),
      rollingPolicy_(std::move(rollingPolicy)),
      subtaskIndex_(subtaskIndex),
      outputFileConfig_(outputFileConfig) {
}

void Buckets::initializeState(
    std::shared_ptr<ListState<int, int, std::byte[]>>& bucketStates,
    std::shared_ptr<ListState<int, int, long>>& partCounterState) {
}

void Buckets::commitUpToCheckpoint(long checkpointId) {
  
  auto activeBucketIt = activeBuckets_.begin();

  /**
  LOG.info(
    "Subtask {} received completion notification for checkpoint with id={}.",
    subtaskIndex_,
    checkpointId);
  */

  while (activeBucketIt != activeBuckets_.end()) {
    auto& bucket = activeBucketIt->second;
    bucket->onSuccessfulCompletionOfCheckpoint(checkpointId);

    if (!bucket->isActive()) {
      // We've dealt with all the pending files and the writer for this bucket is not
      // currently open.
      // Therefore this bucket is currently inactive and we can remove it from our state.
      activeBucketIt = activeBuckets_.erase(activeBucketIt);
      notifyBucketInactive(bucket.get());
    } else {
      ++activeBucketIt;
    }
  }
}

void Buckets::snapshotState(
    long checkpointId,
    std::shared_ptr<ListState<int, int, std::byte[]>>& bucketStatesContainer,
    std::shared_ptr<ListState<int, int, long>>& partCounterStateContainer) {
  /**
  Preconditions.checkState(
        bucketWriter_ != null && bucketStateSerializer != null,
        "sink has not been initialized");

  LOG.info(
      "Subtask {} checkpointing for checkpoint with id={} (max part counter={}).",
        subtaskIndex,
        checkpointId,
        maxPartCounter);

  bucketStatesContainer.clear();

  snapshotActiveBuckets(checkpointId, bucketStatesContainer);
  partCounterStateContainer.update(Collections.singletonList(maxPartCounter));
  */
}

void Buckets::onProcessingTime(long timestamp) {
  for (auto& [ignore, bucket] : activeBuckets_) {
      bucket->onProcessingTime(timestamp);
  }
}

std::shared_ptr<Bucket> Buckets::onElement(
    RowVectorPtr& value,
    long currentProcessingTime,
    long elementTimestamp,
    long currentWatermark) {
  // setting the values in the bucketer context
  bucketerContext_.update(elementTimestamp, currentWatermark, currentProcessingTime);

  BucketID bucketId = bucketAssigner_->getBucketId(value, bucketerContext_);
  std::shared_ptr<Bucket> bucket = getOrCreateBucketForBucketId(bucketId);
  bucket->write(value, currentProcessingTime);

  // we update the global max counter here because as buckets become inactive and
  // get removed from the list of active buckets, at the time when we want to create
  // another part file for the bucket, if we start from 0 we may overwrite previous parts.

  maxPartCounter_ = std::max(maxPartCounter_, bucket->getPartCounter());
  return bucket;
}

void Buckets::closePartFileForBucket(BucketID& bucketID) {
  auto bucketItr = activeBuckets_.find(bucketID);
  if (bucketItr != activeBuckets_.end()) {
      bucketItr->second->closePartFile();
  }
}

void Buckets::close() {
  for (auto& [ignore, bucket] : activeBuckets_) {
      bucket->disposePartFile();
  }
}

void Buckets::notifyBucketCreate(Bucket* bucket) {
  if (bucketLifeCycleListener_ != nullptr) {
    bucketLifeCycleListener_->bucketCreated(bucket);
  }
}

void Buckets::notifyBucketInactive(Bucket* bucket) {
  if (bucketLifeCycleListener_ != nullptr) {
    bucketLifeCycleListener_->bucketInactive(bucket);
  }
}

void Buckets::setBucketLifeCycleListener(
    BucketLifeCycleListener* bucketLifeCycleListener) {
  VELOX_CHECK_NOT_NULL(bucketLifeCycleListener);
  bucketLifeCycleListener_ = bucketLifeCycleListener;
}

std::shared_ptr<Bucket> Buckets::getOrCreateBucketForBucketId(const BucketID& bucketId) {
  auto bucketItr = activeBuckets_.find(bucketId);
  if (bucketItr == activeBuckets_.end()) {
      std::filesystem::path bucketPath = assembleBucketPath(bucketId);
      auto bucket =
              Bucket::getNew(
                      0, //TODO: use subtaskIndex_,
                      bucketId,
                      bucketPath,
                      maxPartCounter_,
                      bucketWriter_,
                      rollingPolicy_,
                      nullptr, // TODO: fileLifeCycleListener_,
                      outputFileConfig_);
      activeBuckets_.emplace(bucketId, bucket);
      notifyBucketCreate(bucket.get());
      return bucket;
  } else {
    return bucketItr->second;
  }
}

std::filesystem::path Buckets::assembleBucketPath(const BucketID& bucketId) {
  std::filesystem::path path = basePath_;
  if (!bucketId.empty()) {
    path /= bucketId;
  }
  return path;
}
} // namespace facebook::velox::stateful
