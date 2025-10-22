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

#include "velox/experimental/stateful/sink/BucketWriter.h"
#include "velox/experimental/stateful/sink/RollingPolicy.h"
#include "velox/experimental/stateful/sink/FileLifeCycleListener.h"
#include "velox/experimental/stateful/sink/OutputFileConfig.h"

namespace facebook::velox::stateful {

/// This class is related to Bucket in Flink.
class Bucket {
 public:
  Bucket(
      int subtaskIndex,
      const BucketID& bucketId,
      std::filesystem::path& bucketPath,
      long initialPartCounter,
      std::shared_ptr<BucketWriter> bucketWriter,
      std::shared_ptr<RollingPolicy> rollingPolicy,
      std::shared_ptr<FileLifeCycleListener> fileListener,
      const OutputFileConfig& outputFileConfig);

  Bucket(
      int subtaskIndex,
      long initialPartCounter,
      std::shared_ptr<BucketWriter> bucketWriter,
      std::shared_ptr<RollingPolicy> rollingPolicy,
      // std::shared_ptr<BucketState> bucketState,
      std::shared_ptr<FileLifeCycleListener> fileListener,
      const OutputFileConfig& outputFileConfig);

  BucketID bucketID() {
    return bucketId_;
  }

  void merge(Bucket* bucket);

  void write(RowVectorPtr& element, long currentTime);

  void onProcessingTime(long timestamp);

  void disposePartFile();

  bool isActive() {
    return inProgressPart_ != nullptr
        || !pendingFileRecoverablesForCurrentCheckpoint_.empty()
        || !pendingFileRecoverablesPerCheckpoint_.empty();
  }

  void onSuccessfulCompletionOfCheckpoint(long checkpointId);

  InProgressFileWriter::PendingFileRecoverable* closePartFile();

  long getPartCounter() {
    return partCounter_;
  }

  static std::shared_ptr<Bucket> getNew(
      int subtaskIndex,
      const BucketID& bucketId,
      std::filesystem::path& bucketPath,
      long initialPartCounter,
      std::shared_ptr<BucketWriter> bucketWriter,
      std::shared_ptr<RollingPolicy> rollingPolicy,
      std::shared_ptr<FileLifeCycleListener> fileListener,
      const OutputFileConfig& outputFileConfig);

  static std::shared_ptr<Bucket> restore(
      int subtaskIndex,
      long initialPartCounter,
      std::shared_ptr<BucketWriter> bucketWriter,
      std::shared_ptr<RollingPolicy> rollingPolicy,
      // std::shared_ptr<BucketState> bucketState,
      std::shared_ptr<FileLifeCycleListener> fileListener,
      const OutputFileConfig& outputFileConfig);

 private:
  InProgressFileWriter* rollPartFile(long currentTime);
  std::filesystem::path& assembleNewPartPath();
  // BucketState onReceptionOfCheckpoint(long checkpointId);
  void cleanupInProgressFileRecoverables(long checkpointId);

  int subtaskIndex_;

  BucketID bucketId_;

  std::filesystem::path bucketPath_;

  long partCounter_;

  std::shared_ptr<BucketWriter> bucketWriter_;

  std::shared_ptr<RollingPolicy> rollingPolicy_;

  std::shared_ptr<FileLifeCycleListener> fileListener_;

  const OutputFileConfig outputFileConfig_;

  std::map<long, InProgressFileWriter::InProgressFileRecoverable*>
      inProgressFileRecoverablesPerCheckpoint_;

  std::map<long, std::list<InProgressFileWriter::PendingFileRecoverable*>>
      pendingFileRecoverablesPerCheckpoint_;

  std::shared_ptr<InProgressFileWriter> inProgressPart_;

  std::list<InProgressFileWriter::PendingFileRecoverable*>
      pendingFileRecoverablesForCurrentCheckpoint_;
};

} // namespace facebook::velox::stateful
