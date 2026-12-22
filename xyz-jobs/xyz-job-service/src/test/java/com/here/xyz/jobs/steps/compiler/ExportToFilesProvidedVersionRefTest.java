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

package com.here.xyz.jobs.steps.compiler;

import static com.here.xyz.util.Random.randomAlpha;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.here.xyz.XyzSerializable;
import com.here.xyz.XyzSerializable.Static;
import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.datasets.DatasetDescription.Space;
import com.here.xyz.jobs.datasets.Files;
import com.here.xyz.jobs.service.Config;
import com.here.xyz.jobs.steps.impl.transport.ExportSpaceToFiles;
import com.here.xyz.models.hub.Ref;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The export step reports the version ref as the user submitted it, also if the compiler sees the pinned version.
 */
public class ExportToFilesProvidedVersionRefTest {
  private static final String PREFIX = ExportToFilesProvidedVersionRefTest.class.getSimpleName() + "_" + randomAlpha(5);

  @BeforeAll
  public static void setUp() {
    if (Config.instance == null)
      new Config();
  }

  @Test
  public void providedVersionRefIsTheSubmittedRefOfAPinnedSource() {
    String spaceId = PREFIX + "_road";
    Map<String, Object> jobMap = newJob(spaceId).toMap(Static.class);
    jobMap.put("pinRecord", Map.of(spaceId, Map.of("HEAD", "10")));
    Job job = XyzSerializable.fromMap(jobMap, Job.class);

    ExportSpaceToFiles step = compile(job);

    assertEquals(new Ref(Ref.HEAD), step.getProvidedVersionRef());
    assertEquals(new Ref(10), step.getVersionRef());
  }

  @Test
  public void providedVersionRefIsTheSourceRefWithoutPinRecord() {
    ExportSpaceToFiles step = compile(newJob(PREFIX + "_unpinned"));

    assertEquals(new Ref(10), step.getProvidedVersionRef());
    assertEquals(new Ref(10), step.getVersionRef());
  }

  private static Job newJob(String spaceId) {
    return new Job().withId(PREFIX + "_job").withSource(new Space<>().withId(spaceId).withVersionRef(new Ref(10)))
        .withTarget(new Files<>());
  }

  private static ExportSpaceToFiles compile(Job job) {
    return (ExportSpaceToFiles) new ExportToFiles().compile(job).stepStream().findFirst().orElseThrow();
  }
}
