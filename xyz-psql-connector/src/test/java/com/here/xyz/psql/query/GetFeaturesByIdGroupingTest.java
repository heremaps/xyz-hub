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

package com.here.xyz.psql.query;

import static com.here.xyz.models.hub.Space.TABLE_NAME;
import static com.here.xyz.util.db.ConnectorParameters.TableLayout.NEW_LAYOUT;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.events.GetFeaturesByIdEvent;
import com.here.xyz.events.LoadFeaturesEvent;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.psql.query.helpers.FetchExistingIds;
import com.here.xyz.psql.query.helpers.FetchExistingIds.FetchIdsInput;
import com.here.xyz.util.db.SQLQuery;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * The read by ids and {@link FetchExistingIds} on a hash-partitioned head: one arm per group of ids, and today's query wherever the
 * ids are not grouped.
 */
class GetFeaturesByIdGroupingTest {
  private static final List<String> IDS = List.of("a", "b", "c", "d", "e");
  private static final List<List<String>> GROUPS = List.of(List.of("b", "d"), List.of("a", "c", "e"));
  private static final Map<String, Object> CONNECTOR_PARAMS = Map.of("connectorId", "test-connector");

  @Test
  void groupedReadHasOneArmPerGroup() throws Exception {
    for (Function<List<List<String>>, GetFeatures<?, ?>> runner : List.<Function<List<List<String>>, GetFeatures<?, ?>>>of(
        groups -> getFeaturesById(byIdEvent(Map.of(TABLE_NAME, "t")), groups),
        groups -> getFeatureIds(byIdEvent(Map.of(TABLE_NAME, "t")), groups),
        groups -> loadFeatures(loadEvent(1), groups))) {
      SQLQuery query = build(runner.apply(GROUPS));
      String text = query.text();
      assertEquals(1, occurrences(text, " UNION ALL "), text);
      assertTrue(text.contains("id IN (?, ?)") && text.contains("id IN (?, ?, ?)"), text);
      assertFalse(text.contains("= ANY("), text);
      //Each id is bound once, in the arm of its group
      assertEquals(List.of("b", "d", "a", "c", "e"), query.parameters());
    }
  }

  @Test
  void groupedCompositeReadRestrictsEveryDatasetOfAnArm() throws Exception {
    Map<String, Object> params = Map.of(TABLE_NAME, "t", "extends", Map.of("spaceId", "base", TABLE_NAME, "base_t"));
    SQLQuery query = build(getFeaturesById(byIdEvent(params), GROUPS));
    assertFalse(query.text().contains("= ANY("), query.text());
    //The extension and the base dataset of each arm are filtered by the ids of the arm's group
    assertEquals(List.of("b", "d", "b", "d", "a", "c", "e", "a", "c", "e"),
        query.parameters().stream().filter(IDS::contains).toList());
  }

  @Test
  void withoutGroupsTheQueryIsTodays() throws Exception {
    GetFeaturesByIdEvent byId = byIdEvent(Map.of(TABLE_NAME, "t"));
    GetFeaturesByIdEvent allVersions = byIdEvent(Map.of(TABLE_NAME, "t")).withRef(new Ref(Ref.ALL_VERSIONS));
    GetFeaturesByIdEvent composite = byIdEvent(Map.of(TABLE_NAME, "t", "extends", Map.of("spaceId", "base")));

    //Grouping applies, but there are no groups
    assertTodaysFilter(build(getFeaturesById(byId, null)));
    assertTodaysFilter(build(getFeaturesById(composite, null)));
    assertTodaysFilter(build(getFeatureIds(byId, null)));
    assertTodaysFilter(build(loadFeatures(loadEvent(1), null)));

    //Grouping does not apply: the same query as without groups, and the groups are not even loaded
    assertGroupsNotUsed(groups -> {
      GetFeatures<?, ?> runner = getFeaturesById(byId, groups);
      runner.setTableLayout(NEW_LAYOUT);
      return runner;
    });
    assertGroupsNotUsed(groups -> getFeaturesById(allVersions, groups));
    assertGroupsNotUsed(groups -> loadFeatures(loadEvent(10), groups));
  }

  @Test
  void groupedFetchExistingIdsHasOneArmPerGroup() throws Exception {
    SQLQuery query = new GroupedFetchExistingIds(GROUPS).build();
    String text = query.text();
    assertEquals(1, occurrences(text, " UNION ALL "), text);
    assertTrue(text.contains("WHERE id IN (?, ?)") && text.contains("WHERE id IN (?, ?, ?)"), text);
    assertFalse(text.contains("= ANY("), text);
    //Each id is bound once, in the arm of its group
    assertEquals(List.of("b", "d", "a", "c", "e"), query.parameters());
  }

  @Test
  void withoutGroupsFetchExistingIdsIsTodays() throws Exception {
    SQLQuery query = new GroupedFetchExistingIds(null).build();
    assertEquals("/*labels({\"queryId\":\"test\"})*/ SELECT id FROM \"public\".\"t\" WHERE id = ANY(?)", query.text());
    assertEquals(1, query.parameters().size());
    assertArrayEquals(IDS.toArray(), (Object[]) query.parameters().get(0));
  }

  private static void assertTodaysFilter(SQLQuery query) {
    assertTrue(query.text().contains("id = ANY(?)"), query.text());
    assertFalse(query.text().contains(" IN (?"), query.text());
  }

  private static void assertGroupsNotUsed(Function<List<List<String>>, GetFeatures<?, ?>> runner) throws Exception {
    SQLQuery todays = build(runner.apply(null));
    GetFeatures<?, ?> withGroups = runner.apply(GROUPS);
    SQLQuery query = build(withGroups);
    assertEquals(todays.text(), query.text());
    assertArrayEquals(todays.parameters().toArray(), query.parameters().toArray());
    assertEquals(0, ((Grouped) withGroups).loads());
  }

  private static SQLQuery build(GetFeatures<?, ?> runner) throws Exception {
    return ((Grouped) runner).build().withQueryId("test").substitute();
  }

  private static int occurrences(String text, String part) {
    return text.split(Pattern.quote(part), -1).length - 1;
  }

  private static GetFeaturesByIdEvent byIdEvent(Map<String, Object> params) {
    return new GetFeaturesByIdEvent()
        .withSpace("s")
        .withParams(params)
        .withConnectorParams(CONNECTOR_PARAMS)
        .withIds(IDS);
  }

  private static LoadFeaturesEvent loadEvent(int versionsToKeep) {
    Map<String, String> idsMap = new LinkedHashMap<>();
    IDS.forEach(id -> idsMap.put(id, null));
    return (LoadFeaturesEvent) new LoadFeaturesEvent()
        .withIdsMap(idsMap)
        .withSpace("s")
        .withParams(Map.of(TABLE_NAME, "t"))
        .withConnectorParams(CONNECTOR_PARAMS)
        .withVersionsToKeep(versionsToKeep);
  }

  private interface Grouped {
    int loads();

    SQLQuery build() throws Exception;
  }

  private static class GroupedFetchExistingIds extends FetchExistingIds {
    private final FetchIdsInput input;
    private final List<List<String>> groups;

    GroupedFetchExistingIds(List<List<String>> groups) throws Exception {
      this(new FetchIdsInput("t", IDS), groups);
    }

    private GroupedFetchExistingIds(FetchIdsInput input, List<List<String>> groups) throws Exception {
      super(input);
      this.input = input;
      this.groups = groups;
    }

    @Override
    protected List<List<String>> loadIdGroups(FetchIdsInput input) {
      return groups;
    }

    @Override
    protected String getSchema() {
      return "public";
    }

    SQLQuery build() throws Exception {
      return buildQuery(input).withQueryId("test").substitute();
    }
  }

  private static GetFeatures<?, ?> getFeaturesById(GetFeaturesByIdEvent event, List<List<String>> groups) {
    try {
      return new GroupedGetFeaturesById(event, groups);
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private static GetFeatures<?, ?> getFeatureIds(GetFeaturesByIdEvent event, List<List<String>> groups) {
    try {
      return new GroupedGetFeatureIds(event, groups);
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private static GetFeatures<?, ?> loadFeatures(LoadFeaturesEvent event, List<List<String>> groups) {
    try {
      return new GroupedLoadFeatures(event, groups);
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private static class GroupedGetFeaturesById extends GetFeaturesById implements Grouped {
    private final GetFeaturesByIdEvent event;
    private final List<List<String>> groups;
    private int loads;

    GroupedGetFeaturesById(GetFeaturesByIdEvent event, List<List<String>> groups) throws Exception {
      super(event);
      this.event = event;
      this.groups = groups;
    }

    @Override
    protected List<List<String>> loadIdGroups(GetFeaturesByIdEvent event) {
      loads++;
      return groups;
    }

    @Override
    protected String getSchema() {
      return "public";
    }

    @Override
    public int loads() {
      return loads;
    }

    @Override
    public SQLQuery build() throws Exception {
      return buildQuery(event);
    }
  }

  private static class GroupedGetFeatureIds extends GetFeatureIds implements Grouped {
    private final GetFeaturesByIdEvent event;
    private final List<List<String>> groups;
    private int loads;

    GroupedGetFeatureIds(GetFeaturesByIdEvent event, List<List<String>> groups) throws Exception {
      super(event);
      this.event = event;
      this.groups = groups;
    }

    @Override
    protected List<List<String>> loadIdGroups(GetFeaturesByIdEvent event) {
      loads++;
      return groups;
    }

    @Override
    protected String getSchema() {
      return "public";
    }

    @Override
    public int loads() {
      return loads;
    }

    @Override
    public SQLQuery build() throws Exception {
      return buildQuery(event);
    }
  }

  private static class GroupedLoadFeatures extends LoadFeatures implements Grouped {
    private final LoadFeaturesEvent event;
    private final List<List<String>> groups;
    private int loads;

    GroupedLoadFeatures(LoadFeaturesEvent event, List<List<String>> groups) throws Exception {
      super(event);
      this.event = event;
      this.groups = groups;
    }

    @Override
    protected List<List<String>> loadIdGroups(LoadFeaturesEvent event) {
      loads++;
      return groups;
    }

    @Override
    protected String getSchema() {
      return "public";
    }

    @Override
    public int loads() {
      return loads;
    }

    @Override
    public SQLQuery build() throws Exception {
      return buildQuery(event);
    }
  }
}
