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
#include "velox/experimental/stateful/sink/InProgressFileWriter.h"
#include <memory>

namespace facebook::velox::stateful {

/// This class is related to BucketWriter in Flink.
class BucketWriter {
 public:
  class PendingFile {
   public:
    virtual void commit() = 0;

    virtual void commitAfterRecovery() = 0;
  };

  virtual std::unique_ptr<InProgressFileWriter> openNewInProgressFile(
      BucketID& bucketID, std::filesystem::path path, long creationTime) = 0;

  virtual std::unique_ptr<InProgressFileWriter> resumeInProgressFileFrom(
      BucketID& bucketID,
      InProgressFileWriter::InProgressFileRecoverable& inProgressFileSnapshot,
      long creationTime) = 0;

  virtual PendingFile recoverPendingFile(
      InProgressFileWriter::PendingFileRecoverable& pendingFileRecoverable) = 0;

  virtual bool cleanupInProgressFileRecoverable(
      InProgressFileWriter::InProgressFileRecoverable& inProgressFileRecoverable) = 0;
};

} // namespace facebook::velox::stateful
