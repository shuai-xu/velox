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

#include "velox/experimental/stateful/sink/PartitionCommitPredicate.h"
#include "velox/common/base/Exceptions.h"

namespace facebook::velox::stateful {

/// This class is related to PartitionCommitPredicate in Flink.
std::unique_ptr<PartitionCommitPredicate>
    PartitionCommitPredicate::createPartitionTimeCommitPredicate(
        long partitionCommitDelay,
        const std::string& partitionTimeExtractKind,
        const std::string& partitionTimeExtractorPattern,
        const std::string& partitionTimeExtractorFormatter,
        const std::vector<std::string>& partitionKeys) {
  return std::move(std::make_unique<PartitionTimeCommitPredicate>(
      partitionCommitDelay,
      partitionTimeExtractKind,
      partitionTimeExtractorPattern,
      partitionTimeExtractorFormatter,
      partitionKeys));
}

std::unique_ptr<PartitionCommitPredicate>
    PartitionCommitPredicate::createProcTimeCommitPredicate(
        long partitionCommitDelay) {
  return std::make_unique<ProcTimeCommitPredicate>(partitionCommitDelay);
}

std::unique_ptr<PartitionCommitPredicate> PartitionCommitPredicate::create(
    const std::string& partitionCommitTrigger,
    long partitionCommitDelay,
    const std::string& partitionTimeExtractKind,
    const std::string& partitionTimeExtractorPattern,
    const std::string& partitionTimeExtractorFormatter,
    const std::vector<std::string>& partitionKeys) {
  if (std::string("partition_time") == partitionCommitTrigger) {
    return std::move(createPartitionTimeCommitPredicate(
        partitionCommitDelay,
        partitionTimeExtractKind,
        partitionTimeExtractorPattern,
        partitionTimeExtractorFormatter,
        partitionKeys));
  } else if (std::string("process_time") == partitionCommitTrigger) {
    return std::move(createProcTimeCommitPredicate(partitionCommitDelay));
  } else {
      VELOX_FAIL("Unsupported partition commit trigger: {}", partitionCommitTrigger);
  }
}
} // namespace facebook::velox::stateful
