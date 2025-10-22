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

namespace facebook::velox::stateful {

/// This class is related to BucketAssigner in Flink.
class BucketAssigner {
 public:
  class Context {
   public:
    virtual long currentProcessingTime() = 0;

    virtual long currentWatermark() = 0;

    virtual long timestamp() = 0;
  };

  virtual BucketID getBucketId(RowVectorPtr& element, Context& context) = 0;
};

class TableBucketAssigner : public BucketAssigner {

 public:
  TableBucketAssigner() {
  }

  BucketID getBucketId(RowVectorPtr& element, Context& context) override {
    return "";
  }
};
} // namespace facebook::velox::stateful
