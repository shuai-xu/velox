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
#include "velox/experimental/stateful/StreamFileWriter.h"

#include <iostream>

namespace facebook::velox::stateful {

StreamFileWriter::StreamFileWriter(
    std::unique_ptr<exec::Operator> empty,
    long bucketCheckInterval,
    std::unique_ptr<BucketsBuilder> bucketsBuilder,
    std::shared_ptr<OperatorStateStore> operatorStateStore,
    std::shared_ptr<InternalTimerService<int, int>> processingTimeService,
    const std::vector<std::string>& partitionKeys,
    bool hasPartitionCommitPolicy,
    const std::string& partitionCommitTrigger,
    long partitionCommitDelay,
    const std::string& partitionTimeExtractKind,
    const std::string& partitionTimeExtractorPattern,
    const std::string& partitionTimeExtractorFormatter,
    std::vector<std::unique_ptr<StatefulOperator>> targets)
    : StatefulOperator(std::move(empty), std::move(targets)),
      bucketCheckInterval_(bucketCheckInterval),
      bucketsBuilder_(std::move(bucketsBuilder)),
      operatorStateStore_(std::move(operatorStateStore)),
      processingTimeService_(std::move(processingTimeService)),
      partitionKeys_(partitionKeys),
      hasPartitionCommitPolicy_(hasPartitionCommitPolicy),
      partitionCommitTrigger_(partitionCommitTrigger),
      partitionCommitDelay_(partitionCommitDelay),
      partitionTimeExtractKind_(partitionTimeExtractKind),
      partitionTimeExtractorPattern_(partitionTimeExtractorPattern),
      partitionTimeExtractorFormatter_(partitionTimeExtractorFormatter) {
  VELOX_CHECK(StatefulOperator::targets().empty());
}

void StreamFileWriter::initialize() {
  StatefulOperator::initialize();
  if (isPartitionCommitTriggerEnabled()) {
    partitionCommitPredicate_ =
        std::move(PartitionCommitPredicate::create(
            partitionCommitTrigger_,
            partitionCommitDelay_,
            partitionTimeExtractKind_,
            partitionTimeExtractorPattern_,
            partitionTimeExtractorFormatter_,
            partitionKeys_));
  }
  // TODO: use subtask index
  buckets_ = std::move(bucketsBuilder_->createBuckets(0));

  // Set listener before the initialization of Buckets.
  buckets_->setBucketLifeCycleListener(this);

  // buckets_->setFileLifeCycleListener(AbstractStreamingWriter.this::onPartFileOpened);

  // TODO: use context
  helper_ =
      std::make_unique<StreamingFileSinkHelper>(
          buckets_,
          operatorStateStore_,
          processingTimeService_,
          false,
          bucketCheckInterval_);
  StateDescriptor stateDesc = StateDescriptor("end_of_input_state");
  endOfInputState_ = std::move(operatorStateStore_->getListState<bool>(stateDesc));
  std::list<bool> previousState = endOfInputState_->get(0, 0);
  endOfInput_ =
      !previousState.empty() &&
      std::find(previousState.begin(), previousState.end(), false) == previousState.end();
}

bool StreamFileWriter::isFinished() {
  return false;
}

void StreamFileWriter::addInput(RowVectorPtr input) {
  helper_->onElement(
      input,
      processingTimeService_->currentProcessingTime(),
      -1, // TODO: support element timestamp
      currentWatermark());
}

void StreamFileWriter::close() {
  endOfInput_ = true;
  buckets_->onProcessingTime(LONG_MAX);
  helper_->snapshotState(LONG_MAX);
  pushWatermark(LONG_MAX, 1);
  commitUpToCheckpoint(LONG_MAX);
  StatefulOperator::close();
  helper_->close();
}

void StreamFileWriter::getOutput() {
}

void StreamFileWriter::notifyCheckpointComplete(long checkpointId) {
  StatefulOperator::notifyCheckpointComplete(checkpointId);
  if (!endOfInput_) {
      commitUpToCheckpoint(checkpointId);
  }
}

void StreamFileWriter::bucketCreated(Bucket* bucket) {
  auto partition = bucket->bucketID();
  currentNewPartitions_.insert(partition);
  inProgressPartitions_.emplace(
      partition, processingTimeService_->currentProcessingTime());
}

void StreamFileWriter::snapshotState(long checkpointId) {
  closePartFileForPartitions();
  StatefulOperator::snapshotState(checkpointId);
  helper_->snapshotState(checkpointId);
  newPartitions_.emplace(checkpointId, currentNewPartitions_);
  currentNewPartitions_.clear();
}

void StreamFileWriter::bucketInactive(Bucket* bucket) {
  auto partition = bucket->bucketID();
  committablePartitions_.insert(partition);
  inProgressPartitions_.erase(partition);
}

void StreamFileWriter::onPartFileOpened(std::string& s, std::filesystem::path& newPath) {
}

bool StreamFileWriter::isPartitionCommitTriggerEnabled() {
  return partitionKeys_.size() > 0 && hasPartitionCommitPolicy_;
}

void StreamFileWriter::closePartFileForPartitions() {
  if (partitionCommitPredicate_ != nullptr) {
    auto iterator = inProgressPartitions_.begin();
    while (iterator != inProgressPartitions_.end()) {
      std::string partition = iterator->first;
      long creationTime = iterator->second;
      PartitionCommitPredicate::PredicateContext predicateContext =
          PartitionCommitPredicate::createPredicateContext(
              partition,
              creationTime,
              processingTimeService_->currentProcessingTime(),
              currentWatermark());
      if (partitionCommitPredicate_->isPartitionCommittable(predicateContext)) {
          // if partition is committable, close in-progress part file in this partition
          buckets_->closePartFileForBucket(partition);
          iterator = inProgressPartitions_.erase(iterator);
      } else {
          ++iterator;
      }
    }
  }
}

void StreamFileWriter::commitUpToCheckpoint(long checkpointId) {
  helper_->commitUpToCheckpoint(checkpointId);

  auto endItr = newPartitions_.upper_bound(checkpointId);
  std::set<std::string> partitions = committablePartitions_;
  committablePartitions_.clear();
  for (auto it = newPartitions_.begin(); it != endItr; ++it) {
      partitions.insert(it->second.begin(), it->second.end());
  }

  auto outNodeId = op()->planNodeId();
  pushToTask(
      std::make_shared<PartitionCommitInfo>(
          outNodeId,
          checkpointId,
          0, // TODO: get from runtime context
          1,
          partitions));
}
} // namespace facebook::velox::stateful
