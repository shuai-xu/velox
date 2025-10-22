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
#include "velox/experimental/stateful/sink/Bucket.h"

namespace facebook::velox::stateful {

Bucket::Bucket(
    int subtaskIndex,
    const BucketID& bucketId,
    std::filesystem::path& bucketPath,
    long initialPartCounter,
    std::shared_ptr<BucketWriter> bucketWriter,
    std::shared_ptr<RollingPolicy> rollingPolicy,
    std::shared_ptr<FileLifeCycleListener> fileListener,
    const OutputFileConfig& outputFileConfig)
    : subtaskIndex_(subtaskIndex),
      bucketId_(bucketId),
      bucketPath_(bucketPath),
      partCounter_(initialPartCounter),
      bucketWriter_(std::move(bucketWriter)),
      rollingPolicy_(std::move(rollingPolicy)),
      fileListener_(std::move(fileListener)),
      outputFileConfig_(outputFileConfig) {
}

Bucket::Bucket(
    int subtaskIndex,
    long initialPartCounter,
    std::shared_ptr<BucketWriter> bucketWriter,
    std::shared_ptr<RollingPolicy> rollingPolicy,
    // std::shared_ptr<BucketState> bucketState,
    std::shared_ptr<FileLifeCycleListener> fileListener,
    const OutputFileConfig& outputFileConfig)
    : subtaskIndex_(subtaskIndex),
      bucketId_(""),
      bucketPath_(""),
      partCounter_(initialPartCounter),
      bucketWriter_(std::move(bucketWriter)),
      rollingPolicy_(std::move(rollingPolicy)),
      fileListener_(std::move(fileListener)),
      outputFileConfig_(outputFileConfig) {
  // TODO: enable it
  //restoreInProgressFile(bucketState);
  //commitRecoveredPendingFiles(bucketState);
}

void Bucket::merge(Bucket* bucket) {
}

void Bucket::write(RowVectorPtr& element, long currentTime) {
}

InProgressFileWriter* Bucket::rollPartFile(long currentTime) {
  return nullptr;
}

InProgressFileWriter::PendingFileRecoverable* Bucket::closePartFile() {
  return nullptr;
}

void Bucket::disposePartFile() {
}

void Bucket::onSuccessfulCompletionOfCheckpoint(long checkpointId) {
}

void Bucket::onProcessingTime(long timestamp) {
  if (inProgressPart_ != nullptr
      && rollingPolicy_->shouldRollOnProcessingTime(*inProgressPart_.get(), timestamp)) {
    /**
    if (LOG.isDebugEnabled()) {
      LOG.debug(
          "Subtask {} closing in-progress part file for bucket id={} due to processing time rolling policy "
                  + "(in-progress file created @ {}, last updated @ {} and current time is {}).",
          subtaskIndex,
          bucketId,
          inProgressPart.getCreationTime(),
          inProgressPart.getLastUpdateTime(),
          timestamp);
    }
    */
    closePartFile();
  }
}

// static
std::shared_ptr<Bucket> Bucket::getNew(
    int subtaskIndex,
    const BucketID& bucketId,
    std::filesystem::path& bucketPath,
    long initialPartCounter,
    std::shared_ptr<BucketWriter>bucketWriter,
    std::shared_ptr<RollingPolicy> rollingPolicy,
    std::shared_ptr<FileLifeCycleListener> fileListener,
    const OutputFileConfig& outputFileConfig) {
  return std::make_shared<Bucket>(
      subtaskIndex,
      bucketId,
      bucketPath,
      initialPartCounter,
      bucketWriter,
      rollingPolicy,
      fileListener,
      outputFileConfig);
}

// static
std::shared_ptr<Bucket> Bucket::restore(
    int subtaskIndex,
    long initialPartCounter,
    std::shared_ptr<BucketWriter> bucketWriter,
    std::shared_ptr<RollingPolicy> rollingPolicy,
    // std::shared_ptr<BucketState> bucketState,
    std::shared_ptr<FileLifeCycleListener> fileListener,
    const OutputFileConfig& outputFileConfig) {
  return std::make_shared<Bucket>(
      subtaskIndex,
      initialPartCounter,
      bucketWriter,
      rollingPolicy,
      // bucketState,
      fileListener,
      outputFileConfig);
}
} // namespace facebook::velox::stateful
