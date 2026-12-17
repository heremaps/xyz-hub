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
      "READ_SNAPSHOT", Claim.readSnapshot(KEY, 1_000, HISTORY),
      "READ_HEAD", Claim.readHead(KEY),
      "WRITE_ABOVE", Claim.writeAbove(KEY, 1_000, HISTORY),
      "WRITE", Claim.write(KEY),
      "STRUCTURAL", Claim.structural(KEY));

  private static final Map<String, Boolean> TABLE = Map.ofEntries(
      Map.entry("READ_SNAPSHOT|READ_SNAPSHOT", true),
      Map.entry("READ_SNAPSHOT|READ_HEAD", true),
      Map.entry("READ_SNAPSHOT|WRITE_ABOVE", true),
      Map.entry("READ_SNAPSHOT|WRITE", false),
      Map.entry("READ_SNAPSHOT|STRUCTURAL", false),
      Map.entry("READ_HEAD|READ_HEAD", true),
      Map.entry("READ_HEAD|WRITE_ABOVE", false),
      Map.entry("READ_HEAD|WRITE", false),
      Map.entry("READ_HEAD|STRUCTURAL", false),
      Map.entry("WRITE_ABOVE|WRITE_ABOVE", false),
      Map.entry("WRITE_ABOVE|WRITE", false),
      Map.entry("WRITE_ABOVE|STRUCTURAL", false),
      Map.entry("WRITE|WRITE", false),
      Map.entry("WRITE|STRUCTURAL", false),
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

  private static void assertCompatible(boolean expected, Claim readSnapshot, Claim writeAbove) {
    assertEquals(expected, compatible(readSnapshot, writeAbove));
    assertEquals(expected, compatible(writeAbove, readSnapshot));
  }

  @Test
  void readSnapshotAtHIsCompatible() {
    assertCompatible(true, Claim.readSnapshot(KEY, 957, HISTORY), Claim.writeAbove(KEY, 957, HISTORY));
  }

  @Test
  void readSnapshotAboveHConflicts() {
    //The incident case: the READ_SNAPSHOT reads a version the import writes
    assertCompatible(false, Claim.readSnapshot(KEY, 958, HISTORY), Claim.writeAbove(KEY, 957, HISTORY));
    assertCompatible(false, Claim.readSnapshot(KEY, 958, 100_000), Claim.writeAbove(KEY, 957, 100_000));
  }

  @Test
  void retentionCondition() {
    long h = 5_000_000;
    //versionsToKeep below the threshold
    assertCompatible(false, Claim.readSnapshot(KEY, h, MIN_VERSIONS_TO_KEEP - 1), Claim.writeAbove(KEY, h, HISTORY));
    assertCompatible(false, Claim.readSnapshot(KEY, h, HISTORY), Claim.writeAbove(KEY, h, MIN_VERSIONS_TO_KEEP - 1));
    //No history
    assertCompatible(false, Claim.readSnapshot(KEY, h, 1), Claim.writeAbove(KEY, h, 1));
    //A missing versionsToKeep
    Claim readSnapshotWithoutHistoryInfo = XyzSerializable.fromMap(Map.of("mode", "READ_SNAPSHOT", "version", h), Claim.class);
    Claim writeAboveWithoutHistoryInfo = XyzSerializable.fromMap(Map.of("mode", "WRITE_ABOVE", "version", h), Claim.class);
    assertCompatible(false, readSnapshotWithoutHistoryInfo, Claim.writeAbove(KEY, h, HISTORY));
    assertCompatible(false, Claim.readSnapshot(KEY, h, HISTORY), writeAboveWithoutHistoryInfo);

    //V must stay above H - vtk + MARGIN
    long vtk = MIN_VERSIONS_TO_KEEP, bound = h - vtk + RETENTION_MARGIN;
    assertCompatible(false, Claim.readSnapshot(KEY, bound, vtk), Claim.writeAbove(KEY, h, vtk));
    assertCompatible(true, Claim.readSnapshot(KEY, bound + 1, vtk), Claim.writeAbove(KEY, h, vtk));
    //The minimum of both counts
    assertCompatible(false, Claim.readSnapshot(KEY, bound + 1, vtk), Claim.writeAbove(KEY, h, vtk - 1));

    //A long history allows a READ_SNAPSHOT far below H
    assertCompatible(true, Claim.readSnapshot(KEY, 393, HISTORY), Claim.writeAbove(KEY, h, HISTORY));
  }

  @Test
  void mergeKeepsTheStrictestClaim() {
    assertEquals(Claim.readSnapshot(KEY, 20, 5), plan(Claim.readSnapshot(KEY, 10, 5), Claim.readSnapshot(KEY, 20, 5)).getClaims().get(KEY));
    assertEquals(Claim.readHead(KEY), plan(Claim.readSnapshot(KEY, 10, 5), Claim.readHead(KEY)).getClaims().get(KEY));
    assertEquals(Claim.writeAbove(KEY, 30, 5), plan(Claim.readHead(KEY), Claim.writeAbove(KEY, 30, 5)).getClaims().get(KEY));
    assertEquals(Claim.writeAbove(KEY, 30, 5), plan(Claim.writeAbove(KEY, 40, 5), Claim.writeAbove(KEY, 30, 5)).getClaims().get(KEY));
    assertEquals(Claim.write(KEY), plan(Claim.writeAbove(KEY, 30, 5), Claim.write(KEY)).getClaims().get(KEY));
    assertEquals(Claim.structural(KEY), plan(Claim.write(KEY), Claim.structural(KEY), Claim.readSnapshot(KEY, 1, 5),
        Claim.readHead(KEY), Claim.writeAbove(KEY, 1, 5)).getClaims().get(KEY));
    //The minimum versionsToKeep of all claims on the key
    assertEquals(Claim.writeAbove(KEY, 30, 3), plan(Claim.readSnapshot(KEY, 10, 3), Claim.writeAbove(KEY, 30, 7)).getClaims().get(KEY));
    assertEquals(Claim.readSnapshot(KEY, 20, 2), plan(Claim.readSnapshot(KEY, 10, 2), Claim.readSnapshot(KEY, 20, 9)).getClaims().get(KEY));
    //Other keys stay separate
    AccessPlan plan = plan(Claim.readHead("b"), Claim.readSnapshot("a", 1, 5));
    assertEquals(List.of("a", "b"), new ArrayList<>(plan.getClaims().keySet()));
    assertTrue(plan.isSupported());
  }

  @Test
  void findConflictReturnsTheFirstSharedKey() {
    AccessPlan own = plan(Claim.readHead("c"), Claim.structural("b"), Claim.readSnapshot("a", 1, 5), Claim.readHead("d"));
    AccessPlan other = plan(Claim.write("d"), Claim.write("c"), Claim.readHead("b"), Claim.readHead("a"));
    Conflict conflict = own.findConflict(other);
    assertEquals("b", conflict.resourceKey());
    assertEquals(Claim.structural("b"), conflict.own());
    assertEquals(Claim.readHead("b"), conflict.other());

    assertNull(own.findConflict(plan(Claim.structural("x"), Claim.structural("y"))));
    assertNull(own.findConflict(plan(Claim.readHead("a"), Claim.readSnapshot("c", 7, 5), Claim.readHead("z"))));
  }

  @Test
  void isSupported() {
    assertTrue(plan(Claim.readHead(KEY)).isSupported());
    assertTrue(plan().isSupported());
    assertFalse(XyzSerializable.fromMap(Map.of("schemaVersion", 2, "claims", Map.of()), AccessPlan.class).isSupported());
    assertFalse(XyzSerializable.fromMap(Map.of("claims", Map.of()), AccessPlan.class).isSupported());
    assertFalse(XyzSerializable.fromMap(Map.of("schemaVersion", 1), AccessPlan.class).isSupported());
    assertFalse(XyzSerializable.fromMap(Map.of("schemaVersion", 1, "claims", Map.of(KEY, Map.of("mode", "SHARED"))),
        AccessPlan.class).isSupported());
    assertFalse(XyzSerializable.fromMap(Map.of("schemaVersion", 1, "claims", Map.of(KEY, Map.of("mode", "READ_SNAPSHOT"))),
        AccessPlan.class).isSupported());
    assertFalse(XyzSerializable.fromMap(Map.of("schemaVersion", 1, "claims", Map.of(KEY, Map.of("mode", "WRITE_ABOVE"))),
        AccessPlan.class).isSupported());
  }

  @Test
  void jsonShape() throws Exception {
    String json = plan(Claim.readSnapshot(KEY, 393, HISTORY)).serialize();
    assertEquals("{\"schemaVersion\":1,\"claims\":{\"" + KEY
        + "\":{\"mode\":\"READ_SNAPSHOT\",\"version\":393,\"versionsToKeep\":1000000000}}}", json);

    AccessPlan restored = XyzSerializable.deserialize(json, AccessPlan.class);
    assertTrue(restored.isSupported());
    assertEquals(Claim.readSnapshot(KEY, 393, HISTORY), restored.getClaims().get(KEY));
    assertEquals(KEY, restored.getClaims().get(KEY).getResourceKey());
    assertEquals(json, restored.serialize());

    assertEquals("{\"schemaVersion\":1,\"claims\":{\"a\":{\"mode\":\"WRITE\"},\"b\":{\"mode\":\"READ_HEAD\"}}}",
        plan(Claim.readHead("b"), Claim.write("a")).serialize());
  }

  @Test
  void unknownPropertiesAreIgnored() throws Exception {
    AccessPlan plan = XyzSerializable.deserialize("{\"schemaVersion\":1,\"future\":true,\"claims\":{\"" + KEY
        + "\":{\"mode\":\"WRITE_ABOVE\",\"version\":7,\"versionsToKeep\":10,\"since\":42}}}", AccessPlan.class);
    assertTrue(plan.isSupported());
    assertEquals(Claim.writeAbove(KEY, 7, 10), plan.getClaims().get(KEY));
  }

  private static AccessPlan plan(Claim... claims) {
    return AccessPlan.of(List.of(claims));
  }
}
