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

#include "velox/experimental/stateful/sink/Buckets.h"
#include "velox/experimental/stateful/sink/BucketWriter.h"

namespace facebook::velox::stateful {

/// This class is related to StreamingFileSink.BucketsBuilder in Flink.
class BucketsBuilder {
 public:
  virtual std::unique_ptr<BucketWriter> createBucketWriter() = 0;

  virtual std::shared_ptr<Buckets> createBuckets(int subtaskIndex) = 0;
};

} // namespace facebook::velox::stateful
