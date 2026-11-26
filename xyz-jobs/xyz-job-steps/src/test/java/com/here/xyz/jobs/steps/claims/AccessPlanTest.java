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

package com.here.xyz.jobs.steps.claims;

import static com.here.xyz.jobs.steps.claims.AccessPlan.MIN_VERSIONS_TO_KEEP;
import static com.here.xyz.jobs.steps.claims.AccessPlan.RETENTION_MARGIN;
import static com.here.xyz.jobs.steps.claims.AccessPlan.compatible;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.XyzSerializable;
import com.here.xyz.jobs.steps.claims.AccessPlan.Conflict;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

public class AccessPlanTest {
  private static final String KEY = "space-a";
  private static final long HISTORY = 1_000_000_000L;

  private static final Map<String, Claim> CELLS = Map.of(
      "SNAPSHOT", Claim.snapshot(KEY, 1_000, HISTORY),
      "LIVE", Claim.live(KEY),
      "EXCLUSIVE(H)", Claim.exclusive(KEY, 1_000, HISTORY),
      "EXCLUSIVE", Claim.exclusive(KEY),
      "STRUCTURAL", Claim.structural(KEY));

  private static final Map<String, Boolean> TABLE = Map.ofEntries(
      Map.entry("SNAPSHOT|SNAPSHOT", true),
      Map.entry("SNAPSHOT|LIVE", true),
      Map.entry("SNAPSHOT|EXCLUSIVE(H)", true),
      Map.entry("SNAPSHOT|EXCLUSIVE", false),
      Map.entry("SNAPSHOT|STRUCTURAL", false),
      Map.entry("LIVE|LIVE", true),
      Map.entry("LIVE|EXCLUSIVE(H)", false),
      Map.entry("LIVE|EXCLUSIVE", false),
      Map.entry("LIVE|STRUCTURAL", false),
      Map.entry("EXCLUSIVE(H)|EXCLUSIVE(H)", false),
      Map.entry("EXCLUSIVE(H)|EXCLUSIVE", false),
      Map.entry("EXCLUSIVE(H)|STRUCTURAL", false),
      Map.entry("EXCLUSIVE|EXCLUSIVE", false),
      Map.entry("EXCLUSIVE|STRUCTURAL", false),
      Map.entry("STRUCTURAL|STRUCTURAL", false));

  static Stream<Arguments> tableCells() {
    List<Arguments> cells = new ArrayList<>();
    for (String a : CELLS.keySet())
      for (String b : CELLS.keySet()) {
        Boolean expected = TABLE.containsKey(a + "|" + b) ? TABLE.get(a + "|" + b) : TABLE.get(b + "|" + a);
        cells.add(Arguments.of(a, b, expected));
      }
    return cells.stream();
  }

  @ParameterizedTest(name = "{0} x {1} -> {2}")
  @MethodSource("tableCells")
  void compatibilityTable(String a, String b, boolean expected) {
    assertEquals(expected, compatible(CELLS.get(a), CELLS.get(b)));
  }

  private static void assertCompatible(boolean expected, Claim snapshot, Claim exclusive) {
    assertEquals(expected, compatible(snapshot, exclusive));
    assertEquals(expected, compatible(exclusive, snapshot));
  }

  @Test
  void snapshotAtHIsCompatible() {
    assertCompatible(true, Claim.snapshot(KEY, 957, HISTORY), Claim.exclusive(KEY, 957, HISTORY));
  }

  @Test
  void snapshotAboveHConflicts() {
    //The incident case: the snapshot reads a version the import writes
    assertCompatible(false, Claim.snapshot(KEY, 958, HISTORY), Claim.exclusive(KEY, 957, HISTORY));
    assertCompatible(false, Claim.snapshot(KEY, 958, 100_000), Claim.exclusive(KEY, 957, 100_000));
  }

  @Test
  void retentionCondition() {
    long h = 5_000_000;
    //versionsToKeep below the threshold
    assertCompatible(false, Claim.snapshot(KEY, h, MIN_VERSIONS_TO_KEEP - 1), Claim.exclusive(KEY, h, HISTORY));
    assertCompatible(false, Claim.snapshot(KEY, h, HISTORY), Claim.exclusive(KEY, h, MIN_VERSIONS_TO_KEEP - 1));
    //No history
    assertCompatible(false, Claim.snapshot(KEY, h, 1), Claim.exclusive(KEY, h, 1));
    //A missing versionsToKeep
    Claim snapshotWithoutHistoryInfo = XyzSerializable.fromMap(Map.of("mode", "SNAPSHOT", "version", h), Claim.class);
    Claim exclusiveWithoutHistoryInfo = XyzSerializable.fromMap(Map.of("mode", "EXCLUSIVE", "version", h), Claim.class);
    assertCompatible(false, snapshotWithoutHistoryInfo, Claim.exclusive(KEY, h, HISTORY));
    assertCompatible(false, Claim.snapshot(KEY, h, HISTORY), exclusiveWithoutHistoryInfo);

    //V must stay above H - vtk + MARGIN
    long vtk = MIN_VERSIONS_TO_KEEP, bound = h - vtk + RETENTION_MARGIN;
    assertCompatible(false, Claim.snapshot(KEY, bound, vtk), Claim.exclusive(KEY, h, vtk));
    assertCompatible(true, Claim.snapshot(KEY, bound + 1, vtk), Claim.exclusive(KEY, h, vtk));
    //The minimum of both counts
    assertCompatible(false, Claim.snapshot(KEY, bound + 1, vtk), Claim.exclusive(KEY, h, vtk - 1));

    //A long history allows a snapshot far below H
    assertCompatible(true, Claim.snapshot(KEY, 393, HISTORY), Claim.exclusive(KEY, h, HISTORY));
  }

  @Test
  void mergeKeepsTheStrictestClaim() {
    assertEquals(Claim.snapshot(KEY, 20, 5), plan(Claim.snapshot(KEY, 10, 5), Claim.snapshot(KEY, 20, 5)).getClaims().get(KEY));
    assertEquals(Claim.live(KEY), plan(Claim.snapshot(KEY, 10, 5), Claim.live(KEY)).getClaims().get(KEY));
    assertEquals(Claim.exclusive(KEY, 30, 5), plan(Claim.live(KEY), Claim.exclusive(KEY, 30, 5)).getClaims().get(KEY));
    assertEquals(Claim.exclusive(KEY, 30, 5), plan(Claim.exclusive(KEY, 40, 5), Claim.exclusive(KEY, 30, 5)).getClaims().get(KEY));
    assertEquals(Claim.exclusive(KEY), plan(Claim.exclusive(KEY, 30, 5), Claim.exclusive(KEY)).getClaims().get(KEY));
    assertEquals(Claim.structural(KEY), plan(Claim.exclusive(KEY), Claim.structural(KEY), Claim.snapshot(KEY, 1, 5),
        Claim.live(KEY), Claim.exclusive(KEY, 1, 5)).getClaims().get(KEY));
    //The minimum versionsToKeep of all claims on the key
    assertEquals(Claim.exclusive(KEY, 30, 3), plan(Claim.snapshot(KEY, 10, 3), Claim.exclusive(KEY, 30, 7)).getClaims().get(KEY));
    assertEquals(Claim.snapshot(KEY, 20, 2), plan(Claim.snapshot(KEY, 10, 2), Claim.snapshot(KEY, 20, 9)).getClaims().get(KEY));
    //Other keys stay separate
    AccessPlan plan = plan(Claim.live("b"), Claim.snapshot("a", 1, 5));
    assertEquals(List.of("a", "b"), new ArrayList<>(plan.getClaims().keySet()));
    assertTrue(plan.isSupported());
  }

  @Test
  void findConflictReturnsTheFirstSharedKey() {
    AccessPlan own = plan(Claim.live("c"), Claim.structural("b"), Claim.snapshot("a", 1, 5), Claim.live("d"));
    AccessPlan other = plan(Claim.exclusive("d"), Claim.exclusive("c"), Claim.live("b"), Claim.live("a"));
    Conflict conflict = own.findConflict(other);
    assertEquals("b", conflict.resourceKey());
    assertEquals(Claim.structural("b"), conflict.own());
    assertEquals(Claim.live("b"), conflict.other());

    assertNull(own.findConflict(plan(Claim.structural("x"), Claim.structural("y"))));
    assertNull(own.findConflict(plan(Claim.live("a"), Claim.snapshot("c", 7, 5), Claim.live("z"))));
  }

  @Test
  void isSupported() {
    assertTrue(plan(Claim.live(KEY)).isSupported());
    assertTrue(plan().isSupported());
    assertFalse(XyzSerializable.fromMap(Map.of("schemaVersion", 2, "claims", Map.of()), AccessPlan.class).isSupported());
    assertFalse(XyzSerializable.fromMap(Map.of("claims", Map.of()), AccessPlan.class).isSupported());
    assertFalse(XyzSerializable.fromMap(Map.of("schemaVersion", 1), AccessPlan.class).isSupported());
    assertFalse(XyzSerializable.fromMap(Map.of("schemaVersion", 1, "claims", Map.of(KEY, Map.of("mode", "SHARED"))),
        AccessPlan.class).isSupported());
    assertFalse(XyzSerializable.fromMap(Map.of("schemaVersion", 1, "claims", Map.of(KEY, Map.of("mode", "SNAPSHOT"))),
        AccessPlan.class).isSupported());
  }

  @Test
  void jsonShape() throws Exception {
    String json = plan(Claim.snapshot(KEY, 393, HISTORY)).serialize();
    assertEquals("{\"schemaVersion\":1,\"claims\":{\"" + KEY + "\":{\"mode\":\"SNAPSHOT\",\"version\":393,\"versionsToKeep\":1000000000}}}",
        json);

    AccessPlan restored = XyzSerializable.deserialize(json, AccessPlan.class);
    assertTrue(restored.isSupported());
    assertEquals(Claim.snapshot(KEY, 393, HISTORY), restored.getClaims().get(KEY));
    assertEquals(KEY, restored.getClaims().get(KEY).getResourceKey());
    assertEquals(json, restored.serialize());

    assertEquals("{\"schemaVersion\":1,\"claims\":{\"a\":{\"mode\":\"EXCLUSIVE\"},\"b\":{\"mode\":\"LIVE\"}}}",
        plan(Claim.live("b"), Claim.exclusive("a")).serialize());
  }

  @Test
  void unknownPropertiesAreIgnored() throws Exception {
    AccessPlan plan = XyzSerializable.deserialize("{\"schemaVersion\":1,\"future\":true,\"claims\":{\"" + KEY
        + "\":{\"mode\":\"EXCLUSIVE\",\"version\":7,\"versionsToKeep\":10,\"since\":42}}}", AccessPlan.class);
    assertTrue(plan.isSupported());
    assertEquals(Claim.exclusive(KEY, 7, 10), plan.getClaims().get(KEY));
  }

  private static AccessPlan plan(Claim... claims) {
    return AccessPlan.of(List.of(claims));
  }
}
