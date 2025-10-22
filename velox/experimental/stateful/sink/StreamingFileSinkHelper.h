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

#include "velox/experimental/stateful/InternalTimerService.h"
#include "velox/experimental/stateful/sink/Buckets.h"
#include "velox/experimental/stateful/state/OperatorStateStore.h"

namespace facebook::velox::stateful {

/// This class is related to StreamingFileSinkHelper in Flink.
class StreamingFileSinkHelper : public Triggerable<int, int> {
 public:
  StreamingFileSinkHelper(
      std::shared_ptr<Buckets> buckets,
      std::shared_ptr<OperatorStateStore>& stateStore,
      std::shared_ptr<InternalTimerService<int, int>> procTimeService,
      bool isRestored,
      long bucketCheckInterval);

  void commitUpToCheckpoint(long checkpointId);

  void snapshotState(long checkpointId);

  void onProcessingTime(long timestamp) override;

  void onElement(
      RowVectorPtr& value,
      long currentProcessingTime,
      long elementTimestamp,
      long currentWatermark);

  void close();

 private:
  std::shared_ptr<Buckets> buckets_;

  std::shared_ptr<InternalTimerService<int, int>> procTimeService_;

  long bucketCheckInterval_;

  std::shared_ptr<ListState<int, int, std::byte[]>> bucketStates_;

  std::shared_ptr<ListState<int, int, long>> maxPartCountersState_;
};

} // namespace facebook::velox::stateful
