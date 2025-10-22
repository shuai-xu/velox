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
#include "velox/experimental/stateful/sink/PartFileInfo.h"
#include "velox/vector/ComplexVector.h"
#include "velox/common/time/Timer.h"
#include <filesystem>

namespace facebook::velox::stateful {

/// This class is related to InProgressFileWriter in Flink.
class InProgressFileWriter : public PartFileInfo {
 public:

  class PendingFileRecoverable {
   public:
    virtual std::filesystem::path getPath() = 0;

    /** @return The size of the pending file, -1 if unavailable. */
    virtual long getSize() = 0;
  };

  class InProgressFileRecoverable : public PendingFileRecoverable {
  };

  virtual void write(RowVectorPtr& element, long currentTime) = 0;

  virtual InProgressFileRecoverable persist() = 0;

  virtual PendingFileRecoverable closeForCommit() = 0;

  virtual void dispose() = 0;

  void write(RowVectorPtr& element) {
      write(element, getCurrentTimeMs());
  }
};

} // namespace facebook::velox::stateful
