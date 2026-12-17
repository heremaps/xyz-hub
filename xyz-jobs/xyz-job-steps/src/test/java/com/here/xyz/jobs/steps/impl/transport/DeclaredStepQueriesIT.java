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

import static com.here.xyz.FeatureChange.Operation.DELETE;
import static com.here.xyz.FeatureChange.Operation.INSERT;
import static com.here.xyz.FeatureChange.Operation.UPDATE;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.DEFAULT;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.EXTENSION;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.SUPER;
import static com.here.xyz.jobs.steps.claims.ClaimMode.READ_HEAD;
import static com.here.xyz.jobs.steps.claims.ClaimMode.READ_SNAPSHOT;
import static com.here.xyz.jobs.steps.claims.ClaimMode.WRITE_ABOVE;
import static com.here.xyz.jobs.steps.impl.transport.ExportSpaceToFiles.PatchOutputType.CONSISTENT;
import static com.here.xyz.jobs.steps.impl.transport.ExportSpaceToFiles.PatchOutputType.LEGACY;
import static com.here.xyz.models.hub.Ref.HEAD;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

import com.here.xyz.FeatureChange.Operation;
import com.here.xyz.events.ContextAwareEvent.SpaceContext;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.claims.ClaimMode;
import com.here.xyz.jobs.steps.impl.transport.ExportSpaceToFiles.PatchOutputType;
import com.here.xyz.jobs.steps.impl.transport.tasks.inputs.ExportInput;
import com.here.xyz.jobs.steps.impl.transport.tools.ImportQueryBuilder;
import com.here.xyz.jobs.util.test.StepTestBase;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.models.hub.Space;
import com.here.xyz.models.hub.Space.Extension;
import com.here.xyz.util.db.SQLQuery;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

/**
 * Compares the claims that the declared step classes reading versioned data declare with the SQL they build, against the local Hub
 * and postgres. No step lambda is involved: the steps are prepared and their query builders are called directly.
 * <p>
 * A READ_SNAPSHOT claim at version V is only sound if every read of that dataset's table is limited to the rows that were active at V,
 * and a read of a table without a claim on its dataset would not be seen by the scheduler at all.
 */
@TestInstance(PER_CLASS)
public class DeclaredStepQueriesIT extends StepTestBase {
  private static final int VERSIONS_TO_KEEP = 1_000_000;
  /** The predicate that selects the HEAD rows */
  private static final Pattern HEAD_CHECK = Pattern.compile("next_version\\s*=\\s*9223372036854775807\\b");
  private static final String SCHEMA = "public";

  private final String layerId = SPACE_ID + "_layer";
  private final String baseId = SPACE_ID + "_base";
  private final String pinnedId = SPACE_ID + "_pinned";
  private final String unpinnedId = SPACE_ID + "_unpinned";
  private final String targetId = SPACE_ID + "_target";
  /** Created spaces in creation order, deleted in reverse order, so that composites go before their base. */
  private final List<String> createdSpaces = new ArrayList<>();
  /** The version of the base that the pinned composite extends */
  private long pinnedBaseVersion;
  /** The physical root table of each space */
  private final Map<String, String> rootTables = new HashMap<>();

  @BeforeAll
  public void setUp() {
    createHistorySpace(new Space().withId(layerId));
    putFeatureCollectionToSpace(layerId, createKnownFeatures("layer-a", 5));
    putFeatureCollectionToSpace(layerId, createKnownFeatures("layer-b", 5));
    putFeatureCollectionToSpace(layerId, createKnownFeatures("layer-a", 3));

    createHistorySpace(new Space().withId(baseId));
    putFeatureCollectionToSpace(baseId, createKnownFeatures("base-a", 5));
    putFeatureCollectionToSpace(baseId, createKnownFeatures("base-b", 5));
    putFeatureCollectionToSpace(baseId, createKnownFeatures("base-b", 2));
    //Three versions, so that the pinned base version differs from the versions of the composites (two each)
    pinnedBaseVersion = getStatistics(baseId).getMaxVersion().getValue();

    createHistorySpace(new Space().withId(pinnedId).withExtension(new Extension().withSpaceId(baseId).withVersion(pinnedBaseVersion)));
    createHistorySpace(new Space().withId(unpinnedId).withExtension(new Extension().withSpaceId(baseId)));
    for (String compositeId : List.of(pinnedId, unpinnedId)) {
      putFeatureCollectionToSpace(compositeId, createKnownFeatures(compositeId + "-a", 3));
      putFeatureCollectionToSpace(compositeId, createKnownFeatures(compositeId + "-b", 3));
    }

    //The base moves on after the composites were created
    putFeatureCollectionToSpace(baseId, createKnownFeatures("base-a", 5));
    putFeatureCollectionToSpace(baseId, createKnownFeatures("base-c", 5));

    createHistorySpace(new Space().withId(targetId));
    putFeatureCollectionToSpace(targetId, createKnownFeatures("target", 3));
  }

  @AfterAll
  public void tearDown() {
    for (int i = createdSpaces.size() - 1; i >= 0; i--)
      deleteSpace(createdSpaces.get(i));
  }

  @Test
  public void legacyExportOfALayerReadsTheSnapshot() throws Exception {
    assertSnapshotExportOfALayer(LEGACY);
  }

  @Test
  public void consistentExportOfALayerReadsTheSnapshot() throws Exception {
    assertSnapshotExportOfALayer(CONSISTENT);
  }

  private void assertSnapshotExportOfALayer(PatchOutputType outputType) throws Exception {
    ExportSpaceToFiles export = preparedExport(layerId, null, outputType);
    long v = getStatistics(layerId).getMaxVersion().getValue();
    assertEquals(v, export.getVersionRef().getVersion());
    Map<String, Claim> claims = claimsByKey(export.declareClaims());
    assertEquals(Set.of(layerId), claims.keySet());
    assertClaim(claims.get(layerId), READ_SNAPSHOT, v);

    for (String sql : exportQueries(export, outputType))
      assertExportQueryMatchesClaims(sql, claims);
  }

  @Test
  public void exportOfAPinnedCompositeReadsTheBaseAtThePinnedVersion() throws Exception {
    for (PatchOutputType outputType : List.of(LEGACY, CONSISTENT)) {
      ExportSpaceToFiles export = preparedExport(pinnedId, DEFAULT, outputType);
      assertEquals(Long.valueOf(pinnedBaseVersion), export.getBoundBaseVersion());
      Map<String, Claim> claims = claimsByKey(export.declareClaims());
      assertEquals(Set.of(pinnedId, baseId), claims.keySet());
      assertClaim(claims.get(pinnedId), READ_SNAPSHOT, getStatistics(pinnedId).getMaxVersion().getValue());
      assertClaim(claims.get(baseId), READ_SNAPSHOT, pinnedBaseVersion);

      for (String sql : exportQueries(export, outputType))
        assertExportQueryMatchesClaims(sql, claims);
    }
  }

  @Test
  public void exportOfAnUnpinnedCompositeClaimsReadHeadOnTheBase() throws Exception {
    for (PatchOutputType outputType : List.of(LEGACY, CONSISTENT)) {
      ExportSpaceToFiles export = preparedExport(unpinnedId, DEFAULT, outputType);
      assertNull(export.getBoundBaseVersion());
      Map<String, Claim> claims = claimsByKey(export.declareClaims());
      assertEquals(Set.of(unpinnedId, baseId), claims.keySet());
      assertClaim(claims.get(unpinnedId), READ_SNAPSHOT, getStatistics(unpinnedId).getMaxVersion().getValue());
      assertClaim(claims.get(baseId), READ_HEAD, null);

      for (String sql : exportQueries(export, outputType))
        assertExportQueryMatchesClaims(sql, claims);
    }
  }

  @Test
  public void exportWithContextExtensionClaimsReadHeadOnThePinnedBase() throws Exception {
    for (PatchOutputType outputType : List.of(LEGACY, CONSISTENT)) {
      ExportSpaceToFiles export = preparedExport(pinnedId, EXTENSION, outputType);
      Map<String, Claim> claims = claimsByKey(export.declareClaims());
      assertEquals(Set.of(pinnedId, baseId), claims.keySet());
      assertClaim(claims.get(pinnedId), READ_SNAPSHOT, getStatistics(pinnedId).getMaxVersion().getValue());
      assertClaim(claims.get(baseId), READ_HEAD, null);

      for (String sql : exportQueries(export, outputType))
        assertExportQueryMatchesClaims(sql, claims);
    }
  }

  @Test
  public void exportWithContextSuperClaimsOnlyReadHeadOnTheBase() throws Exception {
    for (PatchOutputType outputType : List.of(LEGACY, CONSISTENT)) {
      ExportSpaceToFiles export = preparedExport(unpinnedId, SUPER, outputType);
      Map<String, Claim> claims = claimsByKey(export.declareClaims());
      assertEquals(Set.of(baseId), claims.keySet());
      assertClaim(claims.get(baseId), READ_HEAD, null);

      for (String sql : exportQueries(export, outputType)) {
        assertExportQueryMatchesClaims(sql, claims);
        assertTrue(readTables(sql).stream().map(DeclaredStepQueriesIT::rootTableOf).noneMatch(rootTable(unpinnedId)::equals),
            "A SUPER export reads the composite's own table: " + sql);
      }
    }
  }

  @Test
  public void copyOfALayerReadsTheResolvedSourceVersion() throws Exception {
    CopySpace copy = preparedCopy(layerId);
    long v = getStatistics(layerId).getMaxVersion().getValue();
    assertTrue(copy.getSourceVersionRef().isOnlyNumeric(), "The source ref is resolved at submit: " + copy.getSourceVersionRef());
    assertEquals(v, copy.getSourceVersionRef().getVersion());
    Map<String, Claim> claims = claimsByKey(copy.declareClaims());
    assertEquals(Set.of(layerId, targetId), claims.keySet());
    assertClaim(claims.get(layerId), READ_SNAPSHOT, v);
    assertClaim(claims.get(targetId), WRITE_ABOVE, getStatistics(targetId).getMaxVersion().getValue());

    String sql = copy.buildCopyContentQuery(1, 0).toExecutableQueryString();
    assertSnapshotReads(sql, rootTable(layerId), v);
    assertReadTablesAreClaimed(sql, claims);
  }

  @Test
  public void copyOfACompositeReadsNoBase() throws Exception {
    CopySpace copy = preparedCopy(pinnedId);
    long v = getStatistics(pinnedId).getMaxVersion().getValue();
    assertEquals(v, copy.getSourceVersionRef().getVersion());
    Map<String, Claim> claims = claimsByKey(copy.declareClaims());
    assertEquals(Set.of(pinnedId, targetId), claims.keySet());
    assertClaim(claims.get(pinnedId), READ_SNAPSHOT, v);

    String sql = copy.buildCopyContentQuery(1, 0).toExecutableQueryString();
    assertSnapshotReads(sql, rootTable(pinnedId), v);
    assertTrue(readTables(sql).stream().map(DeclaredStepQueriesIT::rootTableOf).noneMatch(rootTable(baseId)::equals),
        "A copy (context EXTENSION) reads the base: " + sql);
    assertReadTablesAreClaimed(sql, claims);
  }

  @Test
  public void importIntoAPinnedCompositeReadsTheBaseAtThePinnedVersion() throws Exception {
    TaskedImportFilesToSpace importStep = preparedImport(pinnedId, null);
    Map<String, Claim> claims = claimsByKey(importStep.declareClaims());
    assertEquals(Set.of(pinnedId, baseId), claims.keySet());
    assertClaim(claims.get(pinnedId), WRITE_ABOVE, getStatistics(pinnedId).getMaxVersion().getValue());
    assertClaim(claims.get(baseId), READ_SNAPSHOT, pinnedBaseVersion);

    SQLQuery expressQuery = expressImportQuery(importStep);
    //The FeatureWriter reads the base at the version that is bound in the tables of its query context
    assertEquals(List.of(rootTable(baseId), rootTable(pinnedId)), expressQuery.getContext().get("tables"));
    assertEquals(Arrays.asList(pinnedBaseVersion, null), expressQuery.getContext().get("tableBoundVersions"));
    assertEquals(SCHEMA + ".\"" + rootTable(baseId) + "\"", expressQuery.getNamedParameters().get("superTable"));
    assertEquals(pinnedBaseVersion, expressQuery.getNamedParameters().get("superBoundVersion"));
  }

  @Test
  public void importWithContextExtensionReadsNoBase() throws Exception {
    TaskedImportFilesToSpace importStep = preparedImport(pinnedId, EXTENSION);
    Map<String, Claim> claims = claimsByKey(importStep.declareClaims());
    assertEquals(Set.of(pinnedId), claims.keySet());
    assertClaim(claims.get(pinnedId), WRITE_ABOVE, getStatistics(pinnedId).getMaxVersion().getValue());

    SQLQuery expressQuery = expressImportQuery(importStep);
    assertNull(expressQuery.getNamedParameters().get("superTable"));
    assertNull(expressQuery.getNamedParameters().get("superBoundVersion"));
  }

  private void createHistorySpace(Space space) {
    assertNotNull(createSpace(space.withVersionsToKeep(VERSIONS_TO_KEEP), false), "The space " + space.getId() + " was not created");
    createdSpaces.add(space.getId());
  }

  private ExportSpaceToFiles preparedExport(String spaceId, SpaceContext context, PatchOutputType outputType) throws Exception {
    ExportSpaceToFiles export = new ExportSpaceToFiles()
        .withSpaceId(spaceId)
        .withJobId(JOB_ID)
        .withOutputType(outputType)
        .withVersionRef(new Ref(HEAD));
    export.setContext(context);
    export.prepare(null, null);
    return export;
  }

  private CopySpace preparedCopy(String sourceId) throws Exception {
    CopySpace copy = new CopySpace()
        .withSpaceId(sourceId)
        .withTargetSpaceId(targetId)
        .withSourceVersionRef(new Ref(HEAD))
        .withJobId(JOB_ID);
    copy.prepare(null, null);
    return copy;
  }

  private TaskedImportFilesToSpace preparedImport(String spaceId, SpaceContext context) throws Exception {
    TaskedImportFilesToSpace importStep = new TaskedImportFilesToSpace()
        .withSpaceId(spaceId)
        .withJobId(JOB_ID)
        .withContext(context)
        .withVersionRef(new Ref(HEAD));
    importStep.prepare(null, null);
    return importStep;
  }

  private static SQLQuery expressImportQuery(TaskedImportFilesToSpace importStep) {
    ImportQueryBuilder queryBuilder = importStep.createTaskQueryBuilder();
    return queryBuilder.buildExpressImportFromTmpTableTaskQuery(1, 1, "owner", 2, true, "{}", "lambda", "region", "PERFORM 1;");
  }

  /**
   * @return The content queries of all task inputs one thread of the export would get, covering the whole i-range of the space
   */
  private List<String> exportQueries(ExportSpaceToFiles export, PatchOutputType outputType) throws Exception {
    long[] iRange = iRange(export);
    List<Operation> operations = outputType == CONSISTENT ? List.of(INSERT, UPDATE, DELETE) : Arrays.asList((Operation) null);
    List<String> queries = new ArrayList<>();
    for (Operation operation : operations) {
      String sql = export.generateContentQueryForExportPlugin(new ExportInput(0, iRange[0], iRange[1], operation));
      assertTrue(Pattern.compile("\\bi >= " + iRange[0] + "(::BIGINT)? AND i <= " + iRange[1] + "\\b").matcher(sql).find(),
          "The i-range filter is missing: " + sql);
      queries.add(sql);
    }
    return queries;
  }

  /**
   * @return The smallest and the largest i of the tables of the space and its base
   */
  private long[] iRange(ExportSpaceToFiles export) throws SQLException {
    List<String> spaceIds = new ArrayList<>(List.of(export.getSpaceId()));
    if (!export.getSpaceId().equals(layerId))
      spaceIds.add(baseId);
    long minI = Long.MAX_VALUE, maxI = Long.MIN_VALUE;
    try (Connection connection = getTestDatabaseConnection(); Statement stmt = connection.createStatement()) {
      for (String spaceId : spaceIds)
        try (ResultSet rs = stmt.executeQuery("SELECT min(i), max(i) FROM " + SCHEMA + ".\"" + rootTable(spaceId) + "\"")) {
          rs.next();
          minI = Math.min(minI, rs.getLong(1));
          maxI = Math.max(maxI, rs.getLong(2));
        }
    }
    return new long[]{minI, maxI};
  }

  private void assertExportQueryMatchesClaims(String sql, Map<String, Claim> claims) {
    for (Claim claim : claims.values())
      if (claim.getClaimMode() == READ_SNAPSHOT)
        assertSnapshotReads(sql, rootTable(claim.getResourceKey()), claim.getVersion());
    assertReadTablesAreClaimed(sql, claims);
  }

  /**
   * Asserts that each read of the table's rows is limited to the rows that were active at version v and never to the HEAD rows.
   */
  private static void assertSnapshotReads(String sql, String table, long v) {
    List<String> rowReads = rowReads(sql, table);
    assertFalse(rowReads.isEmpty(), "The query reads no rows of " + table + ": " + sql);
    Pattern versionCheck = Pattern.compile("(?<!next_)version\\s*<=\\s*" + v + "\\b");
    Pattern nextVersionCheck = Pattern.compile("next_version\\s*>\\s*" + v + "\\b");
    for (String where : rowReads) {
      assertTrue(versionCheck.matcher(where).find(), "A read of " + table + " lacks version <= " + v + ": " + where);
      assertTrue(nextVersionCheck.matcher(where).find(), "A read of " + table + " lacks next_version > " + v + ": " + where);
      assertFalse(HEAD_CHECK.matcher(where).find(), "A read of " + table + " reads the HEAD rows: " + where);
    }
  }

  /**
   * Asserts that every table the query reads belongs to a dataset with a claim.
   */
  private void assertReadTablesAreClaimed(String sql, Map<String, Claim> claims) {
    Set<String> claimedTables = claims.keySet().stream().map(this::rootTable).collect(Collectors.toSet());
    Set<String> readTables = readTables(sql).stream().map(DeclaredStepQueriesIT::rootTableOf).collect(Collectors.toSet());
    assertFalse(readTables.isEmpty(), "The query reads no table: " + sql);
    assertTrue(claimedTables.containsAll(readTables), "The query reads " + readTables + ", but only " + claimedTables
        + " are claimed: " + sql);
  }

  private static Pattern fromTable(String table) {
    return Pattern.compile("FROM\\s+\"?" + SCHEMA + "\"?\\.\"(" + (table == null ? "[^\"]+" : Pattern.quote(table)) + ")\"",
        Pattern.CASE_INSENSITIVE);
  }

  /**
   * @return The names of all tables the query reads from (incl. partitions such as the HEAD partition)
   */
  private static Set<String> readTables(String sql) {
    Set<String> tables = new HashSet<>();
    Matcher matcher = fromTable(null).matcher(sql);
    while (matcher.find())
      tables.add(matcher.group(1));
    return tables;
  }

  private static String rootTableOf(String table) {
    return table.endsWith("_head") ? table.substring(0, table.length() - "_head".length()) : table;
  }

  /**
   * @return The WHERE parts of the reads of the table's rows (incl. its HEAD partition): the text following each
   *     {@code FROM <schema>."<table>"} up to the next UNION or the parenthesis closing the enclosing subquery. Aggregate lookups
   *     without a WHERE part (e.g., the max version) read no rows and are skipped.
   */
  private static List<String> rowReads(String sql, String table) {
    List<String> reads = new ArrayList<>();
    for (String readTable : List.of(table, table + "_head")) {
      Matcher matcher = fromTable(readTable).matcher(sql);
      while (matcher.find()) {
        String where = followingPart(sql, matcher.end());
        if (where.matches("(?is)^\\s*(\\w+\\s+)?WHERE\\b.*"))
          reads.add(where);
      }
    }
    return reads;
  }

  private static String followingPart(String sql, int start) {
    int depth = 0;
    for (int i = start; i < sql.length(); i++) {
      char c = sql.charAt(i);
      if (c == '(')
        depth++;
      else if (c == ')' && --depth < 0)
        return sql.substring(start, i);
      else if (depth == 0 && sql.regionMatches(true, i, "UNION", 0, 5))
        return sql.substring(start, i);
    }
    return sql.substring(start);
  }

  private String rootTable(String spaceId) {
    return rootTables.computeIfAbsent(spaceId, this::getRootTableName);
  }

  private static Map<String, Claim> claimsByKey(List<Claim> claims) {
    assertNotNull(claims, "The step declares no claims");
    Map<String, Claim> byKey = new HashMap<>();
    for (Claim claim : claims)
      assertNull(byKey.put(claim.getResourceKey(), claim), "Two claims on " + claim.getResourceKey() + ": " + claims);
    return byKey;
  }

  private static void assertClaim(Claim claim, ClaimMode mode, Long version) {
    assertNotNull(claim);
    assertEquals(mode, claim.getClaimMode(), "Unexpected claim " + claim);
    assertEquals(version, claim.getVersion(), "Unexpected claim " + claim);
  }
}
