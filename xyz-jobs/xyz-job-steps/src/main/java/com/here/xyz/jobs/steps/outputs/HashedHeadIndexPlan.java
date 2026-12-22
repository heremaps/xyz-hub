/*
 * Copyright (C) 2017-2026 HERE Europe B.V.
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
 *
 * SPDX-License-Identifier: Apache-2.0
 * License-Filename: LICENSE
 */

package com.here.xyz.jobs.steps.outputs;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.here.xyz.util.db.pg.IndexHelper.SystemIndex;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The indexes that the step BuildHashedHeadIndexes has built on each leaf of a hash-partitioned head, for the step that attaches
 * the head: it checks that every leaf has them and builds the same indexes on the head.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class HashedHeadIndexPlan extends ModelBasedOutput {
  private List<String> systemIndexes = List.of();
  private Map<String, String> onDemandDatatypes = new LinkedHashMap<>();

  /**
   * @return The names of the system indexes, see {@link SystemIndex}
   */
  public List<String> getSystemIndexes() {
    return systemIndexes;
  }

  public void setSystemIndexes(List<String> systemIndexes) {
    this.systemIndexes = systemIndexes;
  }

  public HashedHeadIndexPlan withSystemIndexes(List<SystemIndex> systemIndexes) {
    setSystemIndexes(systemIndexes.stream().map(SystemIndex::name).toList());
    return this;
  }

  @JsonIgnore
  public List<SystemIndex> systemIndexList() {
    return systemIndexes.stream().map(SystemIndex::valueOf).toList();
  }

  /**
   * @return The property path of each on-demand index with the datatype its index was built for, in the order of the builds
   */
  public Map<String, String> getOnDemandDatatypes() {
    return onDemandDatatypes;
  }

  public void setOnDemandDatatypes(Map<String, String> onDemandDatatypes) {
    this.onDemandDatatypes = onDemandDatatypes;
  }

  public HashedHeadIndexPlan withOnDemandDatatypes(Map<String, String> onDemandDatatypes) {
    setOnDemandDatatypes(new LinkedHashMap<>(onDemandDatatypes));
    return this;
  }
}
