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

import static com.fasterxml.jackson.annotation.JsonInclude.Include.ALWAYS;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * What an import has actually changed in the target space (see {@link FeatureStatistics} for the meaning of each count).
 * The four counts add up to the featureCount, the rows of the input files.
 * NOTE: Only registered if the import has counted all its rows, so a missing output means "not counted".
 */
@JsonInclude(ALWAYS)
@JsonIgnoreProperties(ignoreUnknown = true)
public class WrittenFeatureCounts extends ModelBasedOutput {
  private long featureCount;
  private long insertedCount;
  private long updatedCount;
  private long deletedCount;
  private long unchangedCount;

  /**
   * @return The counts of the statistics, or null if the statistics have no counts
   */
  public static WrittenFeatureCounts of(FeatureStatistics statistics) {
    if (statistics.getInsertedCount() == null || statistics.getUpdatedCount() == null || statistics.getDeletedCount() == null
        || statistics.getUnchangedCount() == null)
      return null;
    return new WrittenFeatureCounts()
        .withFeatureCount(statistics.getFeatureCount())
        .withInsertedCount(statistics.getInsertedCount())
        .withUpdatedCount(statistics.getUpdatedCount())
        .withDeletedCount(statistics.getDeletedCount())
        .withUnchangedCount(statistics.getUnchangedCount());
  }

  public long getFeatureCount() {
    return featureCount;
  }

  public void setFeatureCount(long featureCount) {
    this.featureCount = featureCount;
  }

  public WrittenFeatureCounts withFeatureCount(long featureCount) {
    setFeatureCount(featureCount);
    return this;
  }

  public long getInsertedCount() {
    return insertedCount;
  }

  public void setInsertedCount(long insertedCount) {
    this.insertedCount = insertedCount;
  }

  public WrittenFeatureCounts withInsertedCount(long insertedCount) {
    setInsertedCount(insertedCount);
    return this;
  }

  public long getUpdatedCount() {
    return updatedCount;
  }

  public void setUpdatedCount(long updatedCount) {
    this.updatedCount = updatedCount;
  }

  public WrittenFeatureCounts withUpdatedCount(long updatedCount) {
    setUpdatedCount(updatedCount);
    return this;
  }

  public long getDeletedCount() {
    return deletedCount;
  }

  public void setDeletedCount(long deletedCount) {
    this.deletedCount = deletedCount;
  }

  public WrittenFeatureCounts withDeletedCount(long deletedCount) {
    setDeletedCount(deletedCount);
    return this;
  }

  public long getUnchangedCount() {
    return unchangedCount;
  }

  public void setUnchangedCount(long unchangedCount) {
    this.unchangedCount = unchangedCount;
  }

  public WrittenFeatureCounts withUnchangedCount(long unchangedCount) {
    setUnchangedCount(unchangedCount);
    return this;
  }
}
