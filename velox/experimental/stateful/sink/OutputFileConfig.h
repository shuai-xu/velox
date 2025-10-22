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

namespace facebook::velox::stateful {

/// This class is related to OutputFileConfig in Flink.
class OutputFileConfig {
 public:
  OutputFileConfig(const std::string& partPrefix, const std::string& partSuffix)
      : partPrefix(partPrefix), partSuffix(partSuffix) {
  }

  OutputFileConfig(const OutputFileConfig& other)
      : partPrefix(other.partPrefix), partSuffix(other.partSuffix) {
  }

  std::string getPartPrefix() {
     return partPrefix;
  }

  std::string getPartSuffix() {
    return partSuffix;
  }

 private:
  std::string partPrefix;

  std::string partSuffix;
};

} // namespace facebook::velox::stateful
