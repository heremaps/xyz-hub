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

package com.here.xyz.jobs.steps.impl.transport;

import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.estimatedUncompressedInputBytes;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.requestsWriterCapacity;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.XyzSerializable;
import com.here.xyz.XyzSerializable.Public;
import com.here.xyz.XyzSerializable.Static;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.jobs.steps.inputs.UploadUrl;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * An import into an empty layer with a large input requests the raised minimum capacity of its database writer.
 */
class TaskedImportFilesToSpaceWriterCapacityTest {
  private static final long THRESHOLD = 256L * 1024 * 1024 * 1024;
  private static final List<String> FIELDS = List.of("writerCapacityRequested", "writerCapacityRequestedAt", "writerClusterId",
      "inputByteSize", "inputFileCount");

  /**
   * Creating a step reads the config. Do not rely on another test class in the same JVM having created it.
   */
  @BeforeAll
  static void initConfig() {
    if (Config.instance == null)
      new Config();
  }

  @Test
  void featureWriterImportNeverRequests() {
    assertFalse(requestsWriterCapacity(true, 10 * THRESHOLD, THRESHOLD));
  }

  @Test
  void inputBelowTheThresholdDoesNotRequest() {
    assertFalse(requestsWriterCapacity(false, THRESHOLD - 1, THRESHOLD));
  }

  @Test
  void noThresholdDoesNotRequest() {
    assertFalse(requestsWriterCapacity(false, 10 * THRESHOLD, null));
    assertFalse(requestsWriterCapacity(false, 10 * THRESHOLD, 0L));
    assertFalse(requestsWriterCapacity(false, 10 * THRESHOLD, -1L));
  }

  @Test
  void inputAtOrAboveTheThresholdRequests() {
    assertTrue(requestsWriterCapacity(false, THRESHOLD, THRESHOLD));
    assertTrue(requestsWriterCapacity(false, THRESHOLD + 1, THRESHOLD));
  }

  @Test
  void compressedInputCountsWithItsEstimatedUncompressedSize() {
    List<UploadUrl> inputs = List.of(
        new UploadUrl().withByteSize(100).withCompressed(true),
        new UploadUrl().withByteSize(50).withCompressed(false));
    assertEquals(100 * 12 + 50, estimatedUncompressedInputBytes(inputs));
    assertEquals(0, estimatedUncompressedInputBytes(List.of()));
  }

  @Test
  void decisionIsStoredWithTheStepButNotShownToUsers() throws Exception {
    TaskedImportFilesToSpace step = new TaskedImportFilesToSpace()
        .withWriterCapacityRequested(true)
        .withWriterCapacityRequestedAt(1234)
        .withWriterClusterId("cluster-1")
        .withInputByteSize(THRESHOLD)
        .withInputFileCount(7);
    step.withJobId("jobid");

    String stored = XyzSerializable.serialize(step, Static.class);
    for (String field : FIELDS)
      assertTrue(stored.contains("\"" + field + "\""), stored);
    TaskedImportFilesToSpace restored = (TaskedImportFilesToSpace) XyzSerializable.deserialize(stored, Step.class);
    assertTrue(restored.isWriterCapacityRequested());
    assertEquals(1234, restored.getWriterCapacityRequestedAt());
    assertEquals("cluster-1", restored.getWriterClusterId());
    assertEquals(THRESHOLD, restored.getInputByteSize());
    assertEquals(7, restored.getInputFileCount());

    String shown = XyzSerializable.serialize(step, Public.class);
    for (String field : FIELDS)
      assertFalse(shown.contains("\"" + field + "\""), shown);
  }
}
