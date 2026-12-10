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

import static com.here.xyz.jobs.Job.buildAccessPlan;
import static com.here.xyz.models.hub.Space.TABLE_NAME;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.XyzSerializable;
import com.here.xyz.XyzSerializable.Public;
import com.here.xyz.XyzSerializable.Static;
import com.here.xyz.jobs.datasets.DatasetDescription;
import com.here.xyz.jobs.datasets.DatasetDescription.Space;
import com.here.xyz.jobs.datasets.Datasets;
import com.here.xyz.jobs.datasets.Files;
import com.here.xyz.jobs.service.Config;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.jobs.steps.StepGraph;
import com.here.xyz.jobs.steps.claims.AccessPlan;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.execution.fusion.SimpleTestStep;
import com.here.xyz.jobs.steps.impl.transport.ExportChangedTiles;
import com.here.xyz.jobs.steps.impl.transport.ExportSpaceToFiles;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The access plan a job gets at submit from the claim declarations of its steps and datasets, and how it is persisted.
 */
public class AccessPlanComputationTest {
  private static final int HISTORY = 1_000_000_000;

  @BeforeAll
  public static void init() {
    if (Config.instance == null)
      new Config();
    XyzSerializable.registerSubtypes(StepGraph.class, SimpleTestStep.class);
  }

  @Test
  public void theSpaceCopyChainMergesIntoOneWriteAboveClaimOnTheTarget() {
    Map<String, Object> source = space("s", HISTORY), target = space("t", HISTORY);
    StepGraph steps = graph(
        step("GetNextSpaceVersion", Map.of("spaceId", "t", "maxSpaceVersion", 50), target),
        copy(0, source, target),
        copy(1, source, target),
        step("CopySpacePost", Map.of("spaceId", "t", "maxSpaceVersion", 50), target));
    assertClaims(buildAccessPlan(steps, space("s"), space("t")), Claim.readSnapshot("s", 8, HISTORY), Claim.writeAbove("t", 50, HISTORY));
  }

  @Test
  public void dropIndexesAndAnImportGiveAStructuralClaim() {
    Map<String, Object> target = space("t", HISTORY);
    StepGraph steps = graph(
        step("DropIndexes", Map.of("spaceId", "t"), target),
        step("TaskedImportFilesToSpace", Map.of("spaceId", "t", "versionRef", "HEAD", "targetTableFeatureCount", 10,
            "maxSpaceVersion", 50), target));
    assertClaims(buildAccessPlan(steps, new Files<>(), space("t")), Claim.structural("t"));
  }

  @Test
  public void aJobWithOnlyEmptyClaimsGetsAnEmptyPlan() {
    AccessPlan plan = buildAccessPlan(graph(step("CompressFiles", Map.of())), new Files<>(), new Files<>());
    assertNotNull(plan);
    assertTrue(plan.isSupported());
    assertEquals(Map.of(), plan.getClaims());
  }

  @Test
  public void anUndeclaredStepGivesNoPlan() {
    assertNull(buildAccessPlan(graph(export("s"), new SimpleTestStep<>("param")), space("s"), new Files<>()));
    assertNull(buildAccessPlan(graph(new ExportChangedTiles().withSpaceId("s")), space("s"), new Files<>()));
  }

  @Test
  public void aSubclassOfADeclaredStepGivesNoPlan() {
    assertNull(buildAccessPlan(graph(export("s"), new CustomExport().withSpaceId("s")), space("s"), new Files<>()));
  }

  @Test
  public void aDeclaredStepReturningNullGivesNoPlan() {
    //An export of a nested composite layer declares null
    Step<?> nestedExport = step("ExportSpaceToFiles", Map.of("spaceId", "comp", "versionRef", "9"), composite("comp", "mid"),
        composite("mid", "root"), space("root", HISTORY));
    assertNull(nestedExport.declareClaims());
    assertNull(buildAccessPlan(graph(nestedExport), space("comp"), new Files<>()));
  }

  @Test
  public void anUndeclaredDatasetGivesNoPlan() {
    StepGraph steps = graph(export("s"));
    assertNull(buildAccessPlan(steps, (DatasetDescription) new DatasetDescription.Map().withId("s"), new Files<>()));
    assertNull(buildAccessPlan(steps, new CustomSpace().withId("s"), new Files<>()));
    assertNull(buildAccessPlan(steps, space("s"), new CustomFiles()));
  }

  @Test
  public void spaceAndFilesDatasetsAddNoClaims() {
    StepGraph steps = graph(export("s"));
    Claim expected = Claim.readSnapshot("s", 5, HISTORY);
    assertClaims(buildAccessPlan(steps, space("s"), new Files<>()), expected);
    assertClaims(buildAccessPlan(steps, null, null), expected);
    assertEquals(List.of(), new Files<>().declareClaims(true));
    assertEquals(List.of(), space("s").declareClaims(false));
    assertNull(new DatasetDescription.Map().declareClaims(false));
  }

  @Test
  public void aDatasetsSourceAddsTheClaimsOfItsDatasets() {
    Datasets source = new Datasets().withDatasets(Map.of("input", space("s")));
    assertClaims(buildAccessPlan(graph(export("s")), source, new Files<>()), Claim.readSnapshot("s", 5, HISTORY));
  }

  @Test
  public void aDatasetsSourceWithAnUndeclaredDatasetGivesNoPlan() {
    Datasets source = new Datasets().withDatasets(Map.of("input", new DatasetDescription.Map()));
    assertNull(buildAccessPlan(graph(export("s")), source, new Files<>()));
  }

  @Test
  public void noStepsGiveNoPlan() {
    assertNull(buildAccessPlan(null, space("s"), new Files<>()));
  }

  //Persistence

  @Test
  public void theAccessPlanIsPersistedInTheStaticViewOnly() {
    AccessPlan plan = AccessPlan.of(List.of(Claim.readSnapshot("s", 5, HISTORY), Claim.writeAbove("t", 50, HISTORY)));
    Map<String, Object> persistedJob = exportJob().toMap(Static.class);
    persistedJob.put("accessPlan", plan.toMap());
    Job job = XyzSerializable.fromMap(persistedJob, Job.class);

    Map<String, Object> staticJob = job.toMap(Static.class);
    assertEquals(plan.toMap(), staticJob.get("accessPlan"));
    Job reloaded = XyzSerializable.fromMap(staticJob, Job.class);
    assertTrue(reloaded.getAccessPlan().isSupported());
    assertEquals(plan.getClaims(), reloaded.getAccessPlan().getClaims());

    assertFalse(job.toMap(Public.class).containsKey("accessPlan"));
  }

  @Test
  public void aPlanOfAnotherSchemaVersionIsReadButNotSupported() {
    Map<String, Object> persistedJob = exportJob().toMap(Static.class);
    persistedJob.put("accessPlan", Map.of("schemaVersion", 2, "unknown", 1,
        "claims", Map.of("s", Map.of("mode", "READ_SNAPSHOT", "version", 5, "versionsToKeep", HISTORY))));
    Job job = XyzSerializable.fromMap(persistedJob, Job.class);
    assertNotNull(job.getAccessPlan());
    assertFalse(job.getAccessPlan().isSupported());
  }

  @Test
  public void aJobWithoutAPlanHasNoPlan() {
    Map<String, Object> persistedJob = exportJob().toMap(Static.class);
    assertFalse(persistedJob.containsKey("accessPlan"));
    assertNull(XyzSerializable.fromMap(persistedJob, Job.class).getAccessPlan());
  }

  //Helpers

  public static class CustomExport extends ExportSpaceToFiles {}

  public static class CustomSpace extends Space<CustomSpace> {}

  public static class CustomFiles extends Files<CustomFiles> {}

  private static Job exportJob() {
    return new Job().withId("job").withSource(space("s")).withTarget(new Files<>());
  }

  private static void assertClaims(AccessPlan plan, Claim... expected) {
    assertNotNull(plan);
    assertTrue(plan.isSupported());
    Map<String, String> expectedClaims = new LinkedHashMap<>();
    for (Claim claim : expected)
      expectedClaims.put(claim.getResourceKey(), claim.toString());
    Map<String, String> actualClaims = new LinkedHashMap<>();
    plan.getClaims().forEach((key, claim) -> actualClaims.put(key, claim.toString()));
    assertEquals(expectedClaims, actualClaims);
  }

  private static StepGraph graph(Step<?>... steps) {
    StepGraph graph = new StepGraph();
    for (Step<?> step : steps)
      graph.addExecution(step);
    return graph;
  }

  private static Step<?> export(String spaceId) {
    return step("ExportSpaceToFiles", Map.of("spaceId", spaceId, "versionRef", "5"), space(spaceId, HISTORY));
  }

  private static Step<?> copy(int threadId, Map<String, Object> source, Map<String, Object> target) {
    return step("CopySpace", Map.of("spaceId", "s", "targetSpaceId", "t", "sourceVersionRef", "8", "targetMaxSpaceVersion", 50,
        "threadInfo", List.of(threadId, 2)), source, target);
  }

  @SafeVarargs
  private static Step<?> step(String type, Map<String, Object> fields, Map<String, Object>... spaces) {
    Map<String, Object> map = new HashMap<>(fields);
    map.put("type", type);
    if (spaces.length > 0) {
      Map<String, Object> cachedSpaces = new LinkedHashMap<>();
      for (Map<String, Object> space : spaces)
        cachedSpaces.put((String) space.get("id"), space);
      map.put("cachedSpaces", cachedSpaces);
    }
    Step<?> step = XyzSerializable.fromMap(map, Step.class);
    assertEquals(type, step.getClass().getSimpleName());
    return step;
  }

  private static Space space(String spaceId) {
    return (Space) new Space<>().withId(spaceId);
  }

  private static Map<String, Object> space(String id, int versionsToKeep) {
    Map<String, Object> space = new HashMap<>();
    space.put("id", id);
    space.put("storage", new HashMap<>(Map.of("id", "psql", "params", new HashMap<>(Map.of(TABLE_NAME, id + "_table")))));
    space.put("versionsToKeep", versionsToKeep);
    return space;
  }

  private static Map<String, Object> composite(String id, String baseId) {
    Map<String, Object> space = space(id, HISTORY);
    space.put("extends", new HashMap<>(Map.of("spaceId", baseId)));
    return space;
  }
}
