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

package com.here.xyz.jobs;

import static com.here.xyz.jobs.RuntimeInfo.State.PENDING;
import static com.here.xyz.jobs.RuntimeInfo.State.RUNNING;
import static com.here.xyz.jobs.steps.claims.ClaimMode.READ_HEAD;
import static com.here.xyz.jobs.steps.claims.ClaimMode.WRITE_ABOVE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.here.xyz.XyzSerializable;
import com.here.xyz.XyzSerializable.Public;
import com.here.xyz.XyzSerializable.Static;
import com.here.xyz.jobs.steps.execution.JobExecutor.ResourceConflict;
import java.util.Map;
import org.junit.jupiter.api.Test;

public class RuntimeStatusPendingReasonTest {
  private static final PendingReason REASON = PendingReason.runningConflict(new ResourceConflict("layer-1", WRITE_ABOVE, READ_HEAD),
      "blocking-job", 2);

  @Test
  public void settingTheReasonDoesNotTouchTheStatus() {
    RuntimeStatus status = new RuntimeStatus().withState(PENDING).withUpdatedAt(1_234);
    status.setPendingReason(REASON);
    assertEquals(1_234, status.getUpdatedAt());
    status.withPendingReason(null);
    assertEquals(1_234, status.getUpdatedAt());
  }

  @Test
  public void theReasonIsOnlyShownWhilePending() {
    RuntimeStatus status = new RuntimeStatus().withState(PENDING).withPendingReason(REASON);
    assertEquals(REASON, status.getPendingReason());
    assertTrue(status.toMap(Public.class).containsKey("pendingReason"));
    assertTrue(status.toMap(Static.class).containsKey("pendingReason"));

    status.setState(RUNNING);
    assertNull(status.getPendingReason());
    assertFalse(status.toMap(Public.class).containsKey("pendingReason"));
    assertFalse(status.toMap(Static.class).containsKey("pendingReason"));
    assertFalse(status.toMap().containsKey("pendingReason"));
  }

  @Test
  public void theReasonSurvivesAJsonRoundTrip() throws JsonProcessingException {
    for (PendingReason reason : new PendingReason[] {REASON, PendingReason.olderPending(null, "older-job", 0),
        PendingReason.virtualUnits("db-1"), PendingReason.policy("policy-job", 1), PendingReason.paused()}) {
      RuntimeStatus status = new RuntimeStatus().withState(PENDING).withPendingReason(reason);
      RuntimeStatus deserialized = XyzSerializable.deserialize(status.serialize(Static.class), RuntimeStatus.class);
      assertEquals(reason, deserialized.getPendingReason());
    }
    assertEquals(Map.of("kind", "RUNNING_CONFLICT", "resource", "layer-1", "ownMode", "WRITE_ABOVE", "otherMode", "READ_HEAD",
        "blockingJobId", "blocking-job", "otherBlockers", 2), REASON.toMap());
  }

  @Test
  public void anUnknownKindAndUnknownPropertiesAreDeserialized() throws JsonProcessingException {
    String json = """
        {"state": "PENDING", "updatedAt": 5, "pendingReason": {"kind": "SOME_FUTURE_KIND", "resource": "layer-1",
        "futureProperty": {"nested": true}, "otherBlockers": 3}}""";
    RuntimeStatus status = XyzSerializable.deserialize(json, RuntimeStatus.class);
    PendingReason reason = status.getPendingReason();
    assertEquals("SOME_FUTURE_KIND", reason.getKind());
    assertEquals("layer-1", reason.getResource());
    assertEquals(3, reason.getOtherBlockers());
    assertNull(reason.getBlockingJobId());
    assertEquals(5, status.getUpdatedAt());
  }
}
