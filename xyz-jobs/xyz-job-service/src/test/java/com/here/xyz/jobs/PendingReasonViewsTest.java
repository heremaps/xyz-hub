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

import static com.here.xyz.jobs.PendingReason.EXECUTION_RESOURCE;
import static com.here.xyz.jobs.RuntimeInfo.State.PENDING;
import static com.here.xyz.jobs.steps.claims.ClaimMode.READ_HEAD;
import static com.here.xyz.jobs.steps.claims.ClaimMode.WRITE_ABOVE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.here.xyz.XyzSerializable;
import com.here.xyz.XyzSerializable.Internal;
import com.here.xyz.XyzSerializable.Public;
import com.here.xyz.XyzSerializable.Static;
import com.here.xyz.jobs.steps.execution.JobExecutor.ResourceConflict;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The public API serializes jobs and their status with the {@link Public} view, the admin API with the {@link Internal} view, and
 * the job is stored with the {@link Static} view.
 */
public class PendingReasonViewsTest {
  private static final String DATABASE_NAME = "some-database";
  //The form of Database#toString, which the scheduler uses for the VIRTUAL_UNITS reason
  private static final String DATABASE = "Database{name='" + DATABASE_NAME + "', role=WRITER}";
  private static final String BLOCKING_JOB = "some-blocking-job";
  private static final PendingReason VIRTUAL_UNITS = PendingReason.virtualUnits(DATABASE);
  private static final PendingReason RUNNING_CONFLICT = PendingReason.runningConflict(
      new ResourceConflict("layer-1", WRITE_ABOVE, READ_HEAD), BLOCKING_JOB, 2);

  @Test
  public void thePublicVirtualUnitsReasonNamesNoDatabaseAndNoBlockingJob() {
    Job job = pendingJob(VIRTUAL_UNITS);
    for (String response : publicResponses(job)) {
      assertFalse(response.contains(DATABASE_NAME), response);
      assertFalse(response.contains("executionResource"), response);
      assertFalse(response.contains("blockingJobId"), response);
    }
    assertEquals(Map.of("kind", "VIRTUAL_UNITS", "resource", EXECUTION_RESOURCE, "otherBlockers", 0),
        job.getStatus().toMap(Public.class).get("pendingReason"));
  }

  @Test
  public void thePublicRunningConflictReasonNamesNoBlockingJobAndNoModes() {
    Job job = pendingJob(RUNNING_CONFLICT);
    for (String response : publicResponses(job)) {
      assertFalse(response.contains(BLOCKING_JOB), response);
      assertFalse(response.contains("blockingJobId"), response);
      assertFalse(response.contains("ownMode"), response);
      assertFalse(response.contains("otherMode"), response);
    }
    assertEquals(Map.of("kind", "RUNNING_CONFLICT", "resource", "layer-1", "otherBlockers", 2),
        job.getStatus().toMap(Public.class).get("pendingReason"));
  }

  @Test
  public void theAdminApiAndTheStoredJobKeepTheFullReason() throws JsonProcessingException {
    Map<PendingReason, Map<String, Object>> fullReasons = Map.of(
        VIRTUAL_UNITS, Map.of("kind", "VIRTUAL_UNITS", "resource", EXECUTION_RESOURCE, "executionResource", DATABASE,
            "otherBlockers", 0),
        RUNNING_CONFLICT, Map.of("kind", "RUNNING_CONFLICT", "resource", "layer-1", "ownMode", "WRITE_ABOVE", "otherMode", "READ_HEAD",
            "blockingJobId", BLOCKING_JOB, "otherBlockers", 2));

    for (Map.Entry<PendingReason, Map<String, Object>> fullReason : fullReasons.entrySet()) {
      PendingReason reason = fullReason.getKey();
      Job job = pendingJob(reason);

      //GET /admin/jobs/{jobId} and GET /admin/jobs
      Map<String, Object> adminJob = XyzSerializable.deserialize(XyzSerializable.serialize(job, Internal.class), Map.class);
      assertEquals(fullReason.getValue(), pendingReasonOf(adminJob));
      List<Map<String, Object>> adminJobs = XyzSerializable.deserialize(XyzSerializable.serialize(List.of(job), Internal.class),
          List.class);
      assertEquals(fullReason.getValue(), pendingReasonOf(adminJobs.get(0)));

      //The stored job item and the targeted update of the reason
      Map<String, Object> storedJob = job.toMap(Static.class);
      assertEquals(fullReason.getValue(), pendingReasonOf(storedJob));
      assertEquals(fullReason.getValue(), reason.toMap());
      assertEquals(reason, XyzSerializable.fromMap(storedJob, Job.class).getStatus().getPendingReason());
      assertEquals(reason, XyzSerializable.fromMap(reason.toMap(), PendingReason.class));
    }
  }

  @Test
  public void theLogNamesTheDatabaseAndTheBlockingJob() {
    assertEquals("VIRTUAL_UNITS on " + DATABASE, VIRTUAL_UNITS.toString());
    assertEquals("RUNNING_CONFLICT on layer-1 (own mode WRITE_ABOVE, other mode READ_HEAD), blocked by job " + BLOCKING_JOB
        + " and 2 other job(s)", RUNNING_CONFLICT.toString());
  }

  private static Job pendingJob(PendingReason reason) {
    return new Job()
        .withId("some-job")
        .withStatus(new RuntimeStatus().withState(PENDING).withPendingReason(reason));
  }

  /**
   * @return The bodies of GET /jobs/{jobId}/status (and of PATCH), GET /jobs/{jobId} (and of POST and DELETE) and GET /jobs
   */
  private static List<String> publicResponses(Job job) {
    return List.of(XyzSerializable.serialize(job.getStatus(), Public.class), XyzSerializable.serialize(job, Public.class),
        XyzSerializable.serialize(List.of(job), Public.class));
  }

  private static Object pendingReasonOf(Map<String, Object> job) {
    return ((Map<String, Object>) job.get("status")).get("pendingReason");
  }
}
