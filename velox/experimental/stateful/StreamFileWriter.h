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

#include "velox/experimental/stateful/StatefulOperator.h"
#include "velox/experimental/stateful/StatefulPlanNode.h"
#include "velox/experimental/stateful/InternalTimerService.h"
#include "velox/experimental/stateful/sink/BucketsBuilder.h"
#include "velox/experimental/stateful/sink/StreamingFileSinkHelper.h"
#include "velox/experimental/stateful/sink/PartitionCommitPredicate.h"
#include "velox/experimental/stateful/sink/BucketLifeCycleListener.h"
#include <set>

namespace facebook::velox::stateful {

/// This class is related to StreamFileWriter in Flink.
/// It write the RowVector to files and output PartitionCommitInfo.
class StreamFileWriter : public StatefulOperator, public BucketLifeCycleListener {
 public:
  StreamFileWriter(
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
      std::vector<std::unique_ptr<StatefulOperator>> targets);

  void initialize() override;

  bool isFinished() override;

  void addInput(RowVectorPtr input) override;

  void getOutput() override;

  void close() override;

  std::string name() const override {
    return "StreamFileWriter";
  }

  void snapshotState(long checkpointId) override;
  void notifyCheckpointComplete(long checkpointId) override;
  void bucketCreated(Bucket* bucket) override;
  void bucketInactive(Bucket* bucket) override;

 protected:
  int numInputs() const override {
    return 1;
  }

 private:
  void commitUpToCheckpoint(long checkpointId);
  void onPartFileOpened(std::string& s, std::filesystem::path& newPath);
  bool isPartitionCommitTriggerEnabled();
  void closePartFileForPartitions();

  long bucketCheckInterval_;
  std::shared_ptr<BucketsBuilder> bucketsBuilder_;
  std::shared_ptr<OperatorStateStore> operatorStateStore_;
  std::shared_ptr<InternalTimerService<int, int>> processingTimeService_;
  const std::vector<std::string> partitionKeys_;
  bool hasPartitionCommitPolicy_;
  const std::string partitionCommitTrigger_;
  long partitionCommitDelay_;
  const std::string partitionTimeExtractKind_;
  const std::string partitionTimeExtractorPattern_;
  const std::string partitionTimeExtractorFormatter_;

  std::shared_ptr<Buckets> buckets_;
  std::unique_ptr<StreamingFileSinkHelper> helper_;

  bool endOfInput_;
  std::shared_ptr<ListState<int, int, bool>> endOfInputState_;

  std::set<std::string> currentNewPartitions_;
  std::map<long, std::set<std::string>> newPartitions_;
  std::set<std::string> committablePartitions_;
  std::map<std::string, long> inProgressPartitions_;

  std::shared_ptr<PartitionCommitPredicate> partitionCommitPredicate_;
};

} // namespace facebook::velox::stateful
