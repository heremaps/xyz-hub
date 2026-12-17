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

package com.here.xyz.psql;

import static com.here.xyz.models.hub.Space.TABLE_NAME;
import static com.here.xyz.util.db.pg.IndexHelper.buildOnDemandIndexCreationQuery;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.events.GetStatisticsEvent;
import com.here.xyz.models.hub.Space;
import com.here.xyz.psql.query.GetStatistics;
import com.here.xyz.responses.StatisticsResponse;
import com.here.xyz.responses.StatisticsResponse.PropertyStatistics;
import com.here.xyz.util.db.SQLQuery;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Property keys are data: the SQL functions that build JSON paths from them must quote every segment as a literal.
 */
class PSQLPropertyKeyQuotingIT extends PSQLAbstractIT {
  private static final String KEY_WITH_QUOTE = "it's";
  private static final String KEY_WITH_EXPRESSION = "x'||(SELECT 'z')||'";
  private static final String KEY_WITH_BACKSLASH = "back\\slash";

  private final String table = "key_quoting_" + UUID.randomUUID().toString().replace("-", "");
  private final Map<String, Object> params = Map.of(TABLE_NAME, table);

  @BeforeEach
  void createSpace() throws Exception {
    invokeCreateTestSpace(defaultTestConnectorParams, new Space().withId(table), params);
  }

  @AfterEach
  void deleteSpace() throws Exception {
    invokeDeleteTestSpace(defaultTestConnectorParams, table, params);
  }

  @Test
  void propertyPathQuotesEverySegment() throws Exception {
    assertEquals("'foo'->'bar'", selectText("SELECT xyz_property_path('foo.bar')"));
    assertEquals("'a'->'it''s'", selectText("SELECT xyz_property_path('a.it''s')"));
  }

  @Test
  void statisticsDetectTheDatatypeOfKeysWithQuotes() throws Exception {
    insertFeature("""
        {"type": "Feature", "properties": {"plain": 1, "it's": 2, "x'||(SELECT 'z')||'": "text", "back\\\\slash": true}}
        """);

    Map<String, String> datatypes = statistics().getProperties().getValue().stream()
        .collect(Collectors.toMap(PropertyStatistics::getKey, PropertyStatistics::getDatatype));

    assertEquals("number", datatypes.get("plain"));
    assertEquals("number", datatypes.get(KEY_WITH_QUOTE));
    assertEquals("string", datatypes.get(KEY_WITH_EXPRESSION));
    assertEquals("boolean", datatypes.get(KEY_WITH_BACKSLASH));
  }

  /**
   * Keys with ', ; and a dollar quote whose expressions would have a side effect if they ran: nextval() advances a
   * sequence even when the statement fails and its subtransaction is rolled back, so the sequence shows whether any of
   * them was executed.
   */
  @Test
  void statisticsDontExecuteSqlInKeys() throws Exception {
    //Lower case letters, digits and underscores: the name needs no quoting, and has no dot, which would split the key
    //into a path
    String sequence = table + "_probe";
    new SQLQuery("CREATE SEQUENCE " + sequence).write(LAMBDA.dataSourceProvider);
    try {
      String nextval = "nextval('" + sequence + "')";
      List<String> keys = List.of(
          "a'||(SELECT " + nextval + ")::text||'",
          "b';SELECT " + nextval + ";--",
          "c'||$x$'||(SELECT " + nextval + ")::text||'$x$||'");
      insertFeature("{\"type\": \"Feature\", \"properties\": {"
          + keys.stream().map(key -> "\"" + key + "\": 1").collect(Collectors.joining(", ")) + "}}");

      Map<String, String> datatypes = statistics().getProperties().getValue().stream()
          .collect(Collectors.toMap(PropertyStatistics::getKey, PropertyStatistics::getDatatype));

      assertFalse(Boolean.parseBoolean(selectText("SELECT is_called::text FROM " + sequence)),
          "A property key was executed as SQL");
      keys.forEach(key -> assertEquals("number", datatypes.get(key), "Datatypes: " + datatypes));
    }
    finally {
      new SQLQuery("DROP SEQUENCE IF EXISTS " + sequence).write(LAMBDA.dataSourceProvider);
    }
  }

  /**
   * Table names are identifiers: the statistics quote them, so a name with " and upper case letters works and can't end
   * the identifier.
   */
  @Test
  void statisticsOfATableWhoseNameNeedsQuoting() throws Exception {
    String quotedTable = table + "_Is \"Quoted\"";
    Map<String, Object> quotedParams = Map.of(TABLE_NAME, quotedTable);
    invokeCreateTestSpace(defaultTestConnectorParams, new Space().withId(quotedTable), quotedParams);
    try {
      new SQLQuery("""
          INSERT INTO ${schema}.${table} (id, version, next_version, operation, jsondata)
          VALUES ('feature', 1, max_bigint(), 'I', '{"type": "Feature", "properties": {"plain": 1}}'::JSONB)
          """)
          .withVariable("schema", "public")
          .withVariable("table", quotedTable)
          .write(LAMBDA.dataSourceProvider);

      StatisticsResponse statistics = statistics(quotedParams);

      assertEquals(1L, statistics.getCount().getValue());
      assertEquals("number", statistics.getProperties().getValue().stream()
          .filter(p -> "plain".equals(p.getKey())).findFirst().map(PropertyStatistics::getDatatype).orElse(null));
    }
    finally {
      invokeDeleteTestSpace(defaultTestConnectorParams, quotedTable, quotedParams);
    }
  }

  @Test
  void onDemandIndexOnKeyWithQuote() throws Exception {
    insertFeature("""
        {"type": "Feature", "properties": {"it's": "value"}}
        """);

    buildOnDemandIndexCreationQuery("public", table, KEY_WITH_QUOTE, false).run(LAMBDA.dataSourceProvider);

    List<String> indexes = new SQLQuery("""
        SELECT obj_description(i.indexrelid, 'pg_class') || ' ' || pg_get_indexdef(i.indexrelid)
        FROM pg_index i WHERE i.indrelid = #{table}::regclass
        """)
        .withNamedParameter("table", "public.\"" + table + "\"")
        .run(LAMBDA.dataSourceProvider, rs -> {
          List<String> result = new ArrayList<>();
          while (rs.next())
            result.add(rs.getString(1));
          return result;
        });

    assertTrue(indexes.stream().anyMatch(c -> c != null && c.startsWith("p.name=it's ") && c.contains("'it''s'")),
        "Expected an index on the key with the quote, found: " + indexes);
  }

  private void insertFeature(String jsondata) throws SQLException {
    new SQLQuery("""
        INSERT INTO ${schema}.${table} (id, version, next_version, operation, jsondata)
        VALUES ('feature', 1, max_bigint(), 'I', #{jsondata}::JSONB)
        """)
        .withVariable("schema", "public")
        .withVariable("table", table)
        .withNamedParameter("jsondata", jsondata)
        .write(LAMBDA.dataSourceProvider);
  }

  private String selectText(String sql) throws SQLException {
    return new SQLQuery(sql).run(LAMBDA.dataSourceProvider, rs -> rs.next() ? rs.getString(1) : null);
  }

  private StatisticsResponse statistics() throws Exception {
    return statistics(params);
  }

  private StatisticsResponse statistics(Map<String, Object> params) throws Exception {
    GetStatistics query = new GetStatistics(new GetStatisticsEvent()
        .withSpace("logical-space")
        .withParams(params)
        .withConnectorParams(defaultTestConnectorParams));
    query.setDataSourceProvider(LAMBDA.dataSourceProvider);
    return query.run();
  }
}
