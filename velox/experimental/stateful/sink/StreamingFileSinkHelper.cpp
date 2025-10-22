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
#include "velox/experimental/stateful/sink/StreamingFileSinkHelper.h"

namespace facebook::velox::stateful {

StreamingFileSinkHelper::StreamingFileSinkHelper(
    std::shared_ptr<Buckets> buckets,
    std::shared_ptr<OperatorStateStore>& stateStore,
    std::shared_ptr<InternalTimerService<int, int>> procTimeService,
    bool isRestored,
    long bucketCheckInterval)
    : buckets_(std::move(buckets)),
      procTimeService_(std::move(procTimeService)),
      bucketCheckInterval_(bucketCheckInterval) {
  StateDescriptor bucketStatesDesc = StateDescriptor("bucket-states");
  bucketStates_ = stateStore->getListState<std::byte[]>(bucketStatesDesc);
  StateDescriptor maxPartCountersStateDesc = StateDescriptor("max-part-counter");
  maxPartCountersState_ = stateStore->getUnionListState<long>(maxPartCountersStateDesc);

  if (isRestored) {
    buckets_->initializeState(bucketStates_, maxPartCountersState_);
  }

  long currentProcessingTime = procTimeService_->currentProcessingTime();
  procTimeService_->registerProcessingTimeTimer(0, 0, currentProcessingTime + bucketCheckInterval);
}

void StreamingFileSinkHelper::commitUpToCheckpoint(long checkpointId) {
  buckets_->commitUpToCheckpoint(checkpointId);
}

void StreamingFileSinkHelper::snapshotState(long checkpointId) {
  buckets_->snapshotState(checkpointId, bucketStates_, maxPartCountersState_);
}

void StreamingFileSinkHelper::onProcessingTime(long timestamp) {
  long currentTime = procTimeService_->currentProcessingTime();
  buckets_->onProcessingTime(currentTime);
  procTimeService_->registerProcessingTimeTimer(0, 0, currentTime + bucketCheckInterval_);
}

void StreamingFileSinkHelper::onElement(
    RowVectorPtr& value,
    long currentProcessingTime,
    long elementTimestamp,
    long currentWatermark) {
  buckets_->onElement(value, currentProcessingTime, elementTimestamp, currentWatermark);
}

void StreamingFileSinkHelper::close() {
  buckets_->close();
}
} // namespace facebook::velox::stateful
