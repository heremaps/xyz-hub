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

import static com.here.xyz.models.hub.Space.LAZY_TABLE;
import static com.here.xyz.models.hub.Space.TABLE_NAME;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.jobs.steps.claims.Claim;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The claims each declared step class derives from its persisted fields and space snapshots, without Hub or database.
 */
class StepClaimsTest {
  private static final int HISTORY = 1_000_000_000;
  private static final int BASE_HISTORY = 2_000_000;

  @BeforeAll
  static void initConfig() {
    if (Config.instance == null)
      new Config();
  }

  //ExportSpaceToFiles

  @Test
  void exportOfASingleVersion() {
    Step<?> step = step("ExportSpaceToFiles", Map.of("spaceId", "s", "versionRef", "5"), space("s", HISTORY));
    assertClaims(step, Claim.snapshot("s", 5, HISTORY));
  }

  @Test
  void exportOfARangeClaimsItsEnd() {
    Step<?> step = step("ExportSpaceToFiles", Map.of("spaceId", "s", "versionRef", "3..7"), space("s", HISTORY));
    assertClaims(step, Claim.snapshot("s", 7, HISTORY));
  }

  @Test
  void exportOfASymbolicRefIsLive() {
    Step<?> step = step("ExportSpaceToFiles", Map.of("spaceId", "s", "versionRef", "HEAD"), space("s", HISTORY));
    assertClaims(step, Claim.live("s"));
  }

  @Test
  void exportOfAPinnedCompositeReadsTheBoundBaseVersion() {
    Map<String, Object> fields = Map.of("spaceId", "comp", "versionRef", "9", "context", "DEFAULT", "boundBaseVersion", 4);
    Step<?> step = step("ExportSpaceToFiles", fields, composite("comp", "base", 4L), space("base", BASE_HISTORY));
    assertClaims(step, Claim.snapshot("comp", 9, HISTORY), Claim.snapshot("base", 4, BASE_HISTORY));
  }

  @Test
  void exportOfAnUnpinnedCompositeReadsTheBaseLive() {
    Step<?> step = step("ExportSpaceToFiles", Map.of("spaceId", "comp", "versionRef", "9"), composite("comp", "base", null),
        space("base", BASE_HISTORY));
    assertClaims(step, Claim.snapshot("comp", 9, HISTORY), Claim.live("base"));
  }

  @Test
  void exportWithContextExtensionReadsAPinnedBaseLive() {
    Map<String, Object> fields = Map.of("spaceId", "comp", "versionRef", "9", "context", "EXTENSION", "boundBaseVersion", 4);
    Step<?> step = step("ExportSpaceToFiles", fields, composite("comp", "base", 4L), space("base", BASE_HISTORY));
    assertClaims(step, Claim.snapshot("comp", 9, HISTORY), Claim.live("base"));
  }

  @Test
  void exportWithContextSuperClaimsOnlyTheBase() {
    Map<String, Object> fields = Map.of("spaceId", "comp", "versionRef", "9", "context", "SUPER");
    Step<?> step = step("ExportSpaceToFiles", fields, composite("comp", "base", null), space("base", BASE_HISTORY));
    assertClaims(step, Claim.live("base"));
  }

  @Test
  void exportOfANestedCompositeIsUndeclared() {
    Step<?> step = step("ExportSpaceToFiles", Map.of("spaceId", "comp", "versionRef", "9"), composite("comp", "mid", null),
        composite("mid", "root", null), space("root", HISTORY));
    assertNull(step.declareClaims());
  }

  //TaskedImportFilesToSpace

  @Test
  void importIntoANonEmptyTargetWithHistory() {
    Step<?> step = importStep("t", 10, 50, null, null, space("t", HISTORY));
    assertClaims(step, Claim.exclusive("t", 50, HISTORY));
  }

  @Test
  void importIntoATargetWithoutHistoryIsStructural() {
    assertClaims(importStep("t", 10, 50, null, null, space("t", 1)), Claim.structural("t"));
  }

  @Test
  void importIntoALazyTargetIsStructural() {
    assertClaims(importStep("t", 10, 50, null, null, lazy(space("t", HISTORY))), Claim.structural("t"));
  }

  @Test
  void importIntoAnEmptyTargetIsStructural() {
    assertClaims(importStep("t", 0, 50, null, null, space("t", HISTORY)), Claim.structural("t"));
  }

  @Test
  void importIntoAnUnpinnedCompositeReadsTheBaseLive() {
    Step<?> step = importStep("comp", 0, 50, "DEFAULT", null, composite("comp", "base", null), space("base", BASE_HISTORY));
    assertClaims(step, Claim.exclusive("comp", 50, HISTORY), Claim.live("base"));
  }

  @Test
  void importIntoAPinnedCompositeReadsTheBoundBaseVersion() {
    Step<?> step = importStep("comp", 10, 50, null, 4L, composite("comp", "base", 4L), space("base", BASE_HISTORY));
    assertClaims(step, Claim.exclusive("comp", 50, HISTORY), Claim.snapshot("base", 4, BASE_HISTORY));
  }

  @Test
  void importWithContextExtensionReadsNoBase() {
    Step<?> step = importStep("comp", 10, 50, "EXTENSION", 4L, composite("comp", "base", 4L), space("base", BASE_HISTORY));
    assertClaims(step, Claim.exclusive("comp", 50, HISTORY));
  }

  @Test
  void importIntoANestedCompositeIsUndeclared() {
    Step<?> step = importStep("comp", 10, 50, "EXTENSION", null, composite("comp", "mid", null), composite("mid", "root", null),
        space("root", HISTORY));
    assertNull(step.declareClaims());
  }

  @Test
  void importWithoutHFails() {
    Step<?> step = importStep("t", 10, -1, null, null, space("t", HISTORY));
    assertThrows(IllegalStateException.class, step::declareClaims);
  }

  //GetNextSpaceVersion

  @Test
  void nextVersion() {
    assertClaims(step("GetNextSpaceVersion", Map.of("spaceId", "t", "maxSpaceVersion", 50), space("t", HISTORY)),
        Claim.exclusive("t", 50, HISTORY));
    assertClaims(step("GetNextSpaceVersion", Map.of("spaceId", "t", "maxSpaceVersion", 50), lazy(space("t", HISTORY))),
        Claim.structural("t"));
    assertClaims(step("GetNextSpaceVersion", Map.of("spaceId", "t", "maxSpaceVersion", 50), space("t", 1)), Claim.structural("t"));
    Step<?> withoutH = step("GetNextSpaceVersion", Map.of("spaceId", "t"), space("t", HISTORY));
    assertThrows(IllegalStateException.class, withoutH::declareClaims);
  }

  //CopySpace

  @Test
  void copy() {
    assertClaims(copyStep("8", space("s", HISTORY), space("t", HISTORY)),
        Claim.snapshot("s", 8, HISTORY), Claim.exclusive("t", 50, HISTORY));
  }

  @Test
  void copyOfASymbolicRefReadsTheSourceLive() {
    assertClaims(copyStep("HEAD", space("s", HISTORY), space("t", HISTORY)), Claim.live("s"), Claim.exclusive("t", 50, HISTORY));
    assertClaims(copyStep(null, space("s", 1), space("t", HISTORY)), Claim.live("s"), Claim.exclusive("t", 50, HISTORY));
  }

  @Test
  void copyIntoALazyTargetIsStructural() {
    assertClaims(copyStep("8", space("s", HISTORY), lazy(space("t", HISTORY))), Claim.snapshot("s", 8, HISTORY), Claim.structural("t"));
  }

  @Test
  void copyOfOrIntoANestedCompositeIsUndeclared() {
    assertNull(copyStep("8", composite("s", "mid", null), space("t", HISTORY), composite("mid", "root", null), space("root", HISTORY))
        .declareClaims());
    assertNull(copyStep("8", space("s", HISTORY), composite("t", "mid", null), composite("mid", "root", null), space("root", HISTORY))
        .declareClaims());
  }

  @Test
  void copyWithoutHFails() {
    Map<String, Object> fields = Map.of("spaceId", "s", "targetSpaceId", "t", "sourceVersionRef", "8");
    Step<?> step = step("CopySpace", fields, space("s", HISTORY), space("t", HISTORY));
    assertThrows(IllegalStateException.class, step::declareClaims);
  }

  //CopySpacePost

  @Test
  void copyPost() {
    assertClaims(step("CopySpacePost", Map.of("spaceId", "t", "maxSpaceVersion", 50), space("t", HISTORY)),
        Claim.exclusive("t", 50, HISTORY));
    assertClaims(step("CopySpacePost", Map.of("spaceId", "t", "maxSpaceVersion", 50), space("t", 1)), Claim.structural("t"));
    Step<?> withoutH = step("CopySpacePost", Map.of("spaceId", "t"), space("t", HISTORY));
    assertThrows(IllegalStateException.class, withoutH::declareClaims);
  }

  //Structural and empty claims

  @Test
  void structuralSteps() {
    for (String type : List.of("DropIndexes", "CreateIndex", "AnalyzeSpaceTable", "MarkForMaintenance"))
      assertClaims(step(type, Map.of("spaceId", "t"), space("t", HISTORY)), Claim.structural("t"));
  }

  @Test
  void stepsWithoutClaims() {
    for (String type : List.of("RunEmrJob", "CompressFiles", "S3MetricsCollectorStep", "DelegateStep", "JobInternalDelegateStep"))
      assertEquals(List.of(), step(type, Map.of()).declareClaims(), type);
  }

  //Helpers

  @SafeVarargs
  private static Step<?> importStep(String spaceId, long featureCount, long maxSpaceVersion, String context, Long boundBaseVersion,
      Map<String, Object>... spaces) {
    Map<String, Object> fields = new HashMap<>(Map.of("spaceId", spaceId, "versionRef", "HEAD", "targetTableFeatureCount", featureCount,
        "maxSpaceVersion", maxSpaceVersion));
    if (context != null)
      fields.put("context", context);
    if (boundBaseVersion != null)
      fields.put("boundBaseVersion", boundBaseVersion);
    return step("TaskedImportFilesToSpace", fields, spaces);
  }

  @SafeVarargs
  private static Step<?> copyStep(String sourceVersionRef, Map<String, Object>... spaces) {
    Map<String, Object> fields = new HashMap<>(Map.of("spaceId", "s", "targetSpaceId", "t", "targetMaxSpaceVersion", 50));
    if (sourceVersionRef != null)
      fields.put("sourceVersionRef", sourceVersionRef);
    return step("CopySpace", fields, spaces);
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

  private static Map<String, Object> space(String id, int versionsToKeep) {
    Map<String, Object> params = new HashMap<>(Map.of(TABLE_NAME, id + "_table"));
    Map<String, Object> space = new HashMap<>();
    space.put("id", id);
    space.put("storage", new HashMap<>(Map.of("id", "psql", "params", params)));
    space.put("versionsToKeep", versionsToKeep);
    return space;
  }

  private static Map<String, Object> composite(String id, String baseId, Long baseVersion) {
    Map<String, Object> space = space(id, HISTORY);
    Map<String, Object> extension = new HashMap<>(Map.of("spaceId", baseId));
    if (baseVersion != null)
      extension.put("version", baseVersion);
    space.put("extends", extension);
    return space;
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> lazy(Map<String, Object> space) {
    ((Map<String, Object>) ((Map<String, Object>) space.get("storage")).get("params")).put(LAZY_TABLE, true);
    return space;
  }

  private static void assertClaims(Step<?> step, Claim... expected) {
    assertEquals(describe(List.of(expected)), describe(step.declareClaims()));
  }

  private static List<String> describe(List<Claim> claims) {
    return claims == null ? null : claims.stream().map(claim -> claim.getResourceKey() + ": " + claim).toList();
  }
}
