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

package com.here.xyz.jobs.steps.inputs;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.inputs.InputsFromS3.IncompleteLocationException;
import com.here.xyz.jobs.steps.inputs.InputsFromS3.ReservedBucketException;
import com.here.xyz.util.service.BaseConfig;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class InputsFromS3LocationTest {
  private static final String JOBS_BUCKET = "jobs-bucket";
  private static final String REFERENCES_BUCKET = "references-bucket";
  private static final String FOREIGN_BUCKET = "foreign-bucket";

  private Config previousConfig;
  private BaseConfig previousBaseConfig;

  @BeforeEach
  void setUp() {
    previousConfig = Config.instance;
    previousBaseConfig = BaseConfig.instance;
    Config config = new Config();
    config.JOBS_S3_BUCKET = JOBS_BUCKET;
    config.REFERENCES_BUCKET = REFERENCES_BUCKET;
  }

  @AfterEach
  void tearDown() {
    Config.instance = previousConfig;
    BaseConfig.instance = previousBaseConfig;
  }

  @Test
  void acceptsForeignBucketWithPrefix() {
    assertDoesNotThrow(() -> inputs(FOREIGN_BUCKET, "data/").checkLocation());
  }

  @ParameterizedTest
  @ValueSource(strings = {"someJobId/", "someJobId/inputs/", "x"})
  void rejectsJobsBucket(String prefix) {
    assertThrows(ReservedBucketException.class, () -> inputs(JOBS_BUCKET, prefix).checkLocation());
  }

  @Test
  void rejectsReferencesBucket() {
    assertThrows(ReservedBucketException.class, () -> inputs(REFERENCES_BUCKET, "some/reference/").checkLocation());
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "/", " "})
  void rejectsPrefixThatListsTheWholeBucket(String prefix) {
    assertThrows(IncompleteLocationException.class, () -> inputs(FOREIGN_BUCKET, prefix).checkLocation());
    assertThrows(IncompleteLocationException.class, () -> inputs(JOBS_BUCKET, prefix).checkLocation());
  }

  @Test
  void rejectsMissingPrefix() {
    assertThrows(IncompleteLocationException.class, () -> new InputsFromS3().withBucket(FOREIGN_BUCKET).checkLocation());
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"", " "})
  void rejectsMissingBucket(String bucket) {
    assertThrows(IncompleteLocationException.class, () -> inputs(bucket, "data/").checkLocation());
  }

  @Test
  void ignoresReservedBucketsThatAreNotConfigured() {
    Config.instance.REFERENCES_BUCKET = null;
    assertThrows(ReservedBucketException.class, () -> inputs(JOBS_BUCKET, "data/").checkLocation());
    assertDoesNotThrow(() -> inputs(REFERENCES_BUCKET, "data/").checkLocation());
  }

  /**
   * Both entry points check the location before they access S3, so a reserved bucket is never listed.
   */
  @Test
  void rejectsReservedBucketBeforeAccessingS3() {
    assertThrows(ReservedBucketException.class, () -> inputs(JOBS_BUCKET, "otherJobId/").checkAccessAndPresence());
    assertThrows(ReservedBucketException.class, () -> inputs(JOBS_BUCKET, "otherJobId/").dereference("ownJobId", "inputs"));
    assertThrows(IncompleteLocationException.class, () -> inputs(JOBS_BUCKET, "").checkAccessAndPresence());
    assertThrows(IncompleteLocationException.class, () -> inputs(JOBS_BUCKET, "").dereference("ownJobId", "inputs"));
  }

  private static InputsFromS3 inputs(String bucket, String prefix) {
    return new InputsFromS3().withBucket(bucket).withPrefix(prefix);
  }
}
