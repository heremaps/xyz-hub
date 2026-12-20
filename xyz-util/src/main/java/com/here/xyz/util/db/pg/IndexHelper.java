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

package com.here.xyz.util.db.pg;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeName;
import com.here.xyz.Typed;

import com.here.xyz.util.db.ConnectorParameters.TableLayout;
import com.here.xyz.util.db.SQLQuery;
import org.apache.commons.codec.digest.DigestUtils;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT;
import static com.here.xyz.util.db.ConnectorParameters.TableLayout.OLD_LAYOUT;
import static com.here.xyz.util.db.ConnectorParameters.TableLayout.NEW_LAYOUT;

public class IndexHelper {
  private static final int MAX_IDENTIFIER_BYTES = 63;
  private static final String UNIQUE_SUFFIX = "unique";
  private static final String PRIMARY_KEY_SUFFIX = "primKey";

  @JsonInclude(NON_DEFAULT)
  @JsonIgnoreProperties(ignoreUnknown = true)
  @JsonSubTypes({
          @JsonSubTypes.Type(value = SystemIndex.class, name = "SystemIndex"),
          @JsonSubTypes.Type(value = OnDemandIndex.class, name = "OnDemandIndex")
  })
  public interface Index extends Typed {
    String idxPrefix = "idx_";
    String getIndexName(String tableName);
    String getIndexName();
  }

  @JsonTypeName("SystemIndex")
  public enum SystemIndex implements Index {
    GEO,
    VERSION_ID,
    NEXT_VERSION,
    OPERATION,
    SERIAL,
    VIZ,
    AUTHOR;

    String indexName;

    public String getIndexName() {
      return indexName;
    }

    @Override
    public String getIndexName(String tableName) {
      return switch (this) {
        case SERIAL, VIZ -> idxPrefix + tableName +  "_" + name().toLowerCase();
        case NEXT_VERSION -> idxPrefix + tableName +  "_nextversion";
        case VERSION_ID -> idxPrefix + tableName +  "_versionid";
        default -> idxPrefix + tableName + "_" + getIndexContent().get(0);
      };
    }

    public String getIndexType() {
      return switch (this) {
        case GEO -> "GIST";
        case VERSION_ID, NEXT_VERSION, OPERATION, SERIAL, VIZ, AUTHOR -> "BTREE";
      };
    }

    public List<String> getIndexContent() {
      return switch (this) {
        case GEO -> List.of("geo");
        case VERSION_ID -> List.of("version", "id");
        case NEXT_VERSION -> List.of("next_version");
        case OPERATION -> List.of("operation");
        case SERIAL -> List.of("i");
        case VIZ -> List.of("(left(md5('' || i), 5))");
        case AUTHOR -> List.of("author");
      };
    }

    public static SystemIndex fromString(String name) {
      if (name == null) return null;
      return switch (name.toLowerCase()) {
        case "geo" -> GEO;
        case "versionid" -> VERSION_ID;
        case "nextversion" -> NEXT_VERSION;
        case "operation" -> OPERATION;
        case "serial" -> SERIAL;
        case "viz" -> VIZ;
        case "author" -> AUTHOR;
        default -> null;
      };
    }
  }

  @JsonTypeName("OnDemandIndex")
  public static class OnDemandIndex implements Index {
    private String indexName;
    private String propertyPath;

    public OnDemandIndex() { }

    public OnDemandIndex(String indexName) {
      this.indexName = indexName;
    }

    public String getIndexName() {
      return indexName;
    }

    public OnDemandIndex withIndexName(String indexName) {
      this.indexName = indexName;
      return this;
    }

    public void setPropertyPath(String propertyPath) {
      this.propertyPath = propertyPath;
    }

    public String getPropertyPath() {
      return propertyPath;
    }

    public OnDemandIndex withPropertyPath(String propertyPath) {
      setPropertyPath(propertyPath);
      return this;
    }

    @Override
    public String getIndexName(String tableName) {
      // Take the first 8 characters of md5 hash of the property path
      String shortMd5 = DigestUtils.md5Hex(propertyPath).substring(0, 7);

      return idxPrefix + tableName + "_" + shortMd5 + "_m";
    }
  }

  public static SQLQuery buildCreateIndexQuery(String schema, String table, String columnName, String method) {
    return buildCreateIndexQuery(schema, table, Collections.singletonList(columnName), method);
  }

  public static SQLQuery buildCreateIndexQuery(String schema, String table, Index index) {
    return buildCreateIndexQuery(schema, table, ((SystemIndex)index).getIndexContent(), ((SystemIndex)index).getIndexType(), index.getIndexName(table));
  }

  public static SQLQuery buildCreateIndexQuery(String schema, String table, List<String> columnNames, String method) {
    return buildCreateIndexQuery(schema, table, columnNames, method, "idx_" + table + "_"
        + columnNames
        .stream()
        .map(colName -> colName.replace("_", ""))
        .collect(Collectors.joining()), null);
  }

  public static SQLQuery buildCreateIndexQuery(String schema, String table, String columnNameOrExpression, String method,
      String indexName) {
      return buildCreateIndexQuery(schema, table, Collections.singletonList(columnNameOrExpression), method, indexName, null);
  }

  public static SQLQuery buildSpaceTableIndexQuery(String schema, String table, Index index) {
    return buildCreateIndexQuery(schema, table, ((SystemIndex)index).getIndexContent(), ((SystemIndex)index).getIndexType(), index.getIndexName(table));
  }

  public static SQLQuery buildCreateIndexQuery(String schema, String table, List<String> columnNamesOrExpressions, String method,
      String indexName) {
    return buildCreateIndexQuery(schema, table, columnNamesOrExpressions, method, indexName, null);
  }

  private static SQLQuery buildCreateIndexQuery(String schema, String table, List<String> columnNamesOrExpressions, String method,
      String indexName, String predicate) {
    return buildCreateIndexQuery(schema, table, columnNamesOrExpressions, method, indexName, predicate, false);
  }

  /**
   * @param parentOnly Whether to create the index ON ONLY the given partitioned table, which builds no index on its partitions
   */
  private static SQLQuery buildCreateIndexQuery(String schema, String table, List<String> columnNamesOrExpressions, String method,
      String indexName, String predicate, boolean parentOnly) {
    return new SQLQuery("CREATE INDEX ${{queryComment}} IF NOT EXISTS ${indexName} ON " + (parentOnly ? "ONLY " : "")
        + "${schema}.${table} USING " + method + " (" + String.join(", ", columnNamesOrExpressions) + ") ${{predicate}}")
        .withVariable("schema", schema)
        .withVariable("table", table)
        .withVariable("indexName", indexName)
        .withQueryFragment("predicate", predicate != null ? "WHERE " + predicate : "")
        .withQueryFragment("queryComment", "");
  }

  public static SQLQuery buildDropIndexQuery(String schema, String indexName) {
    return new SQLQuery("DROP INDEX ${{queryComment}} IF EXISTS ${schema}.${indexName} CASCADE")
        .withVariable("schema", schema)
        .withVariable("indexName", indexName)
        .withQueryFragment("queryComment", "");
  }

  public static List<OnDemandIndex> getActivatedSearchableProperties(Map<String, Boolean> searchableProperties) {
    return searchableProperties == null ? List.of() : searchableProperties.entrySet().stream()
            .filter(Map.Entry::getValue)
            .map(entry -> new OnDemandIndex().withPropertyPath(entry.getKey()))
            .collect(Collectors.toList());
  }

  public static SQLQuery buildOnDemandIndexCreationQuery(String schema, String table, String propertyPath, boolean async){
    return buildOnDemandIndexCreationQuery(schema, table, propertyPath, "jsondata", async);
  }

  public static SQLQuery buildOnDemandIndexCreationQuery(String schema, String table, String propertyPath, String targetColumn, boolean async){
    return new SQLQuery((async ? "PERFORM " : "SELECT ") +
            """
            xyz_index_creation_on_property_object(
                #{schema_name},
                #{table_name},
                #{property_name},
                xyz_index_name_for_property(#{table_name}, #{property_name}, #{idx_type}),
                xyz_property_datatype(#{schema_name}, #{table_name}, #{property_name}, #{table_sample_cnt}, #{target_column} ),
                #{idx_type},
                #{target_column}
              )
            """)
            .withNamedParameter("schema_name", schema)
            .withNamedParameter("table_name", table)
            .withNamedParameter("property_name", propertyPath)
            .withNamedParameter("table_sample_cnt", 5000)
            .withNamedParameter("idx_type", "m")
            .withNamedParameter("target_column", targetColumn);
  }

  /**
   * Same as {@link #buildOnDemandIndexCreationQuery(String, String, String, String, boolean)}, but with the datatype and the name
   * of the index given instead of computed for the table, e.g., to give all leaves of a hash-partitioned head the same kind of
   * index with names of their own. The values are embedded as literals, so the text of the query can be executed as is.
   */
  public static SQLQuery buildOnDemandIndexCreationQuery(String schema, String table, String propertyPath, String targetColumn,
      String datatype, String indexName, boolean async) {
    return buildOnDemandIndexCreationQuery(schema, table, propertyPath, targetColumn, datatype, indexName, async, false);
  }

  private static SQLQuery buildOnDemandIndexCreationQuery(String schema, String table, String propertyPath, String targetColumn,
      String datatype, String indexName, boolean async, boolean parentOnly) {
    return new SQLQuery((async ? "PERFORM " : "SELECT ") + "xyz_index_creation_on_property_object("
        + String.join(", ", literal(schema), literal(table), literal(propertyPath), literal(indexName), literal(datatype), "'m'",
        literal(targetColumn)) + (parentOnly ? ", true" : "") + ")");
  }

  /**
   * The name of an index of a leaf of a hash-partitioned head: {@code idx_<leaf>_<suffix>}, or, if that is longer than 63 bytes,
   * {@code idx_<the first 16 hex digits of md5(<leaf>_<suffix>)>_<suffix>}. PostgreSQL would truncate a longer name, so the
   * names of two leaves or of two indexes could become the same, and CREATE INDEX IF NOT EXISTS would skip the second.
   */
  public static String leafIndexName(String leafTable, String suffix) {
    return shortenedName(Index.idxPrefix, leafTable, suffix);
  }

  /**
   * The names of all indexes of a leaf of a hash-partitioned head that {@link #buildLeafIndexQueries} creates, in the order of
   * creation: the index of the unique constraint, the one of the primary key, the system indexes and the on-demand indexes.
   */
  public static List<String> leafIndexNames(String leafTable, List<SystemIndex> systemIndexes, Collection<String> onDemandPropertyPaths) {
    List<String> names = new ArrayList<>(List.of(leafConstraintName(leafTable, UNIQUE_SUFFIX),
        leafConstraintName(leafTable, PRIMARY_KEY_SUFFIX)));
    systemIndexes.forEach(index -> names.add(leafIndexName(leafTable, systemIndexSuffix(index))));
    onDemandPropertyPaths.forEach(propertyPath -> names.add(leafIndexName(leafTable, onDemandIndexSuffix(propertyPath))));
    return names;
  }

  /**
   * Builds the indexes and unique constraints of one leaf of a hash-partitioned head, each statement as a query of its own, so
   * that each index can be committed on its own. The order is the one of {@link #leafIndexNames}: first the unique index on
   * (id, next_version) and its constraint, then the primary key, then the given system indexes and the on-demand indexes.
   * Every statement does nothing if its index or constraint exists already.
   * <p>
   * The unique indexes are turned into constraints with USING INDEX, because the attach of a partition reuses a unique index
   * of the partition for a constraint of the parent only if that index belongs to a constraint itself. The texts of the
   * statements contain no bind parameters, and the DO blocks use the dollar-quote tag {@code $hh$}.
   * </p>
   *
   * @param onDemandDatatypes The datatype of each property path to index, the same for all leaves
   *     (see {@link #buildResolveOnDemandDatatypesQuery}), in the order of creation
   */
  public static List<SQLQuery> buildLeafIndexQueries(String schema, String leafTable, List<SystemIndex> systemIndexes,
      Map<String, String> onDemandDatatypes) {
    List<SQLQuery> queries = new ArrayList<>();
    queries.addAll(buildLeafConstraintQueries(schema, leafTable, UNIQUE_SUFFIX, "UNIQUE", "id, next_version"));
    queries.addAll(buildLeafConstraintQueries(schema, leafTable, PRIMARY_KEY_SUFFIX, "PRIMARY KEY", "id, version, next_version"));
    for (SystemIndex index : systemIndexes)
      queries.add(buildCreateIndexQuery(schema, leafTable, index.getIndexContent(), index.getIndexType(),
          leafIndexName(leafTable, systemIndexSuffix(index)), null));
    onDemandDatatypes.forEach((propertyPath, datatype) -> queries.add(buildOnDemandIndexCreationQuery(schema, leafTable, propertyPath,
        "jsondata", datatype, leafIndexName(leafTable, onDemandIndexSuffix(propertyPath)), false)));
    return queries;
  }

  private static List<SQLQuery> buildLeafConstraintQueries(String schema, String leafTable, String suffix, String constraintType,
      String columns) {
    String name = leafConstraintName(leafTable, suffix);
    return List.of(
        new SQLQuery("CREATE UNIQUE INDEX IF NOT EXISTS ${indexName} ON ${schema}.${table} (" + columns + ")")
            .withVariable("schema", schema)
            .withVariable("table", leafTable)
            .withVariable("indexName", name),
        new SQLQuery("DO $hh$\n"
            + "BEGIN\n"
            + "  IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = format('%I.%I', " + literal(schema) + ", " + literal(leafTable)
            + ")::REGCLASS AND conname = " + literal(name) + "::NAME) THEN\n"
            + "    EXECUTE format('ALTER TABLE %I.%I ADD CONSTRAINT %I " + constraintType + " USING INDEX %I', " + literal(schema) + ", "
            + literal(leafTable) + ", " + literal(name) + ", " + literal(name) + ");\n"
            + "  END IF;\n"
            + "END $hh$"));
  }

  /**
   * Reads the datatype of each given property path from a sample of the given table, e.g., a hash-partitioned head before its
   * leaves get their on-demand indexes. Each row holds a property path (column property_path) and its datatype (column datatype),
   * in the order of the given paths. The datatype of a property of an empty table is "unknown".
   */
  public static SQLQuery buildResolveOnDemandDatatypesQuery(String schema, String headTable, List<String> propertyPaths) {
    return new SQLQuery("SELECT p.path AS property_path, xyz_property_datatype(#{schema}, #{table}, p.path, 5000, 'jsondata') AS datatype "
        + "FROM unnest(" + textArray("path", propertyPaths.size()) + ") WITH ORDINALITY AS p(path, ord) ORDER BY p.ord")
        .withNamedParameter("schema", schema)
        .withNamedParameter("table", headTable)
        .withNamedParameters(namedParameters("path", propertyPaths));
  }

  /**
   * Builds the indexes of the head of a space table whose leaves have their indexes already (see {@link #buildLeafIndexQueries}),
   * without building any index: each index is created ON ONLY the head, then the index of each leaf is attached to it, unless it
   * is attached already. A missing index of a leaf fails the attach. Once all leaves are attached, the index of the head is
   * valid, and the attach of the head to the space table finds it, so it builds no index either.
   * <p>
   * The system indexes of the head get the names {@link SystemIndex#getIndexName(String)} of the head, the on-demand indexes the
   * names {@link OnDemandIndex#getIndexName(String)} of the head, which equal the ones of xyz_index_name_for_property() for the
   * head, so a later index creation on the head finds them by name. The DO blocks use the dollar-quote tag {@code $hh$}.
   * </p>
   *
   * @param leaves The names of the leaves of the head
   * @param onDemandDatatypes The datatype of each property path, as used for the leaves
   */
  public static List<SQLQuery> buildHeadIndexQueries(String schema, String rootTable, List<String> leaves, List<SystemIndex> systemIndexes,
      Map<String, String> onDemandDatatypes) {
    String headTable = rootTable + XyzSpaceTableHelper.HEAD_TABLE_SUFFIX;
    List<SQLQuery> queries = new ArrayList<>();
    for (SystemIndex index : systemIndexes) {
      queries.add(buildCreateIndexQuery(schema, headTable, index.getIndexContent(), index.getIndexType(), index.getIndexName(headTable),
          null, true));
      queries.add(buildAttachLeafIndexesQuery(schema, index.getIndexName(headTable),
          leaves.stream().map(leaf -> leafIndexName(leaf, systemIndexSuffix(index))).toList()));
    }
    onDemandDatatypes.forEach((propertyPath, datatype) -> {
      String indexName = new OnDemandIndex().withPropertyPath(propertyPath).getIndexName(headTable);
      queries.add(new SQLQuery("DO $hh$\nBEGIN\n  " + buildOnDemandIndexCreationQuery(schema, headTable, propertyPath, "jsondata",
          datatype, indexName, true, true).text() + ";\nEND $hh$"));
      queries.add(buildAttachLeafIndexesQuery(schema, indexName,
          leaves.stream().map(leaf -> leafIndexName(leaf, onDemandIndexSuffix(propertyPath))).toList()));
    });
    return queries;
  }

  private static SQLQuery buildAttachLeafIndexesQuery(String schema, String parentIndex, List<String> leafIndexes) {
    return new SQLQuery("DO $hh$\n"
        + "DECLARE\n"
        + "  parent_index REGCLASS := format('%I.%I', " + literal(schema) + ", " + literal(parentIndex) + ")::REGCLASS;\n"
        + "  leaf_index TEXT;\n"
        + "BEGIN\n"
        + "  FOREACH leaf_index IN ARRAY ARRAY[" + leafIndexes.stream()
            .map(leafIndex -> "format('%I.%I', " + literal(schema) + ", " + literal(leafIndex) + ")")
            .collect(Collectors.joining(", ")) + "]::TEXT[] LOOP\n"
        + "    IF NOT EXISTS (SELECT 1 FROM pg_inherits WHERE inhrelid = leaf_index::REGCLASS AND inhparent = parent_index) THEN\n"
        + "      EXECUTE format('ALTER INDEX %s ATTACH PARTITION %s', parent_index, leaf_index);\n"
        + "    END IF;\n"
        + "  END LOOP;\n"
        + "END $hh$");
  }

  /**
   * Lists those of the given index names that are no valid index of a leaf of the hash-partitioned head of the given space
   * table (column missing_index), in the order of the given names, e.g., all names of {@link #leafIndexNames} of all leaves
   * before the head is attached. If the head does not exist or has no leaves, every name is listed.
   */
  public static SQLQuery buildLoadMissingLeafIndexesQuery(String schema, String rootTable, List<String> expectedNames) {
    return new SQLQuery("SELECT e.name AS missing_index FROM unnest(" + textArray("name", expectedNames.size())
        + ") WITH ORDINALITY AS e(name, ord) WHERE NOT EXISTS (SELECT 1 "
        + "FROM xyz_hash_leaves(to_regclass(format('%I.%I', #{schema}::TEXT, #{headTable}::TEXT))) l "
        + "JOIN pg_index i ON i.indrelid = l.leaf JOIN pg_class c ON c.oid = i.indexrelid "
        + "WHERE c.relname = e.name::NAME AND i.indisvalid) ORDER BY e.ord")
        .withNamedParameter("schema", schema)
        .withNamedParameter("headTable", rootTable + XyzSpaceTableHelper.HEAD_TABLE_SUFFIX)
        .withNamedParameters(namedParameters("name", expectedNames));
  }

  private static String leafConstraintName(String leafTable, String suffix) {
    return shortenedName("", leafTable, suffix);
  }

  private static String shortenedName(String prefix, String table, String suffix) {
    String name = prefix + table + "_" + suffix;
    if (name.getBytes(StandardCharsets.UTF_8).length <= MAX_IDENTIFIER_BYTES)
      return name;
    return (prefix.isEmpty() ? "h" : prefix) + DigestUtils.md5Hex(table + "_" + suffix).substring(0, 16) + "_" + suffix;
  }

  /**
   * @return The part of the name of the system index after {@code idx_<table>_}
   */
  private static String systemIndexSuffix(SystemIndex index) {
    return index.getIndexName("").substring((Index.idxPrefix + "_").length());
  }

  /**
   * @return The part of the name of the on-demand index of the property path after {@code idx_<table>_}
   */
  private static String onDemandIndexSuffix(String propertyPath) {
    return new OnDemandIndex().withPropertyPath(propertyPath).getIndexName("").substring((Index.idxPrefix + "_").length());
  }

  private static String textArray(String parameterPrefix, int size) {
    return IntStream.range(0, size).mapToObj(i -> "#{" + parameterPrefix + i + "}")
        .collect(Collectors.joining(", ", "ARRAY[", "]::TEXT[]"));
  }

  private static Map<String, Object> namedParameters(String parameterPrefix, List<String> values) {
    Map<String, Object> parameters = new HashMap<>();
    for (int i = 0; i < values.size(); i++)
      parameters.put(parameterPrefix + i, values.get(i));
    return parameters;
  }

  private static String literal(String value) {
    return "'" + value.replace("'", "''") + "'";
  }

  public static SQLQuery checkIndexType(String schema, String table, String propertyName, int tableSampleCnt) {
    return new SQLQuery("""
        SELECT * FROM xyz_index_creation_on_property_object( #{schema_name}, #{table_name},
            #{property_name}, #{table_sample_cnt} )
        """)
        .withNamedParameter("schema_name", schema)
        .withNamedParameter("table_name", table)
        .withNamedParameter("property_name", propertyName)
        .withNamedParameter("table_sample_cnt", tableSampleCnt);
  }

  public static SQLQuery buildLoadSpaceTableIndicesQuery(String schema, String table) {
    return new SQLQuery("SELECT * FROM xyz_index_list_all_available(#{schema}, #{table});")
            .withNamedParameter("schema", schema)
            .withNamedParameter("table", table);
  }

  public static List<SQLQuery> buildSpaceTableDropIndexQueries(String schema, List<String> indices) {
    return indices.stream()
            .map(index -> buildDropIndexQuery(schema, index))
            .collect(Collectors.toList());
  }

  public static List<SQLQuery> buildSpaceTableIndexQueries(String schema, String table, TableLayout layout) {
    return buildSpaceTableIndexQueries(schema, table, systemIndexes(layout));
  }

  /**
   * Builds the creation queries for the given system indexes, in the order of the list.
   */
  public static List<SQLQuery> buildSpaceTableIndexQueries(String schema, String table, List<SystemIndex> systemIndexes) {
    return systemIndexes.stream()
        .map(index -> buildCreateIndexQuery(schema, table, index.getIndexContent(), index.getIndexType(), index.getIndexName(table)))
        .toList();
  }

  /**
   * @return All system indexes a space table of the given layout gets on creation
   */
  public static List<SystemIndex> systemIndexes(TableLayout layout) {
    if (layout == OLD_LAYOUT)
      return Arrays.asList(SystemIndex.values());
    else if (layout == NEW_LAYOUT)
      return List.of(SystemIndex.GEO, SystemIndex.NEXT_VERSION, SystemIndex.VERSION_ID);

    throw new IllegalArgumentException("Unsupported layout " + layout);
  }

  /**
   * @deprecated Please use only method {@link #buildSpaceTableIndexQueries(String, String, TableLayout)} instead.
   * @param schema
   * @param table
   * @param queryComment
   * @return
   */
  @Deprecated
  public static List<SQLQuery> buildSpaceTableIndexQueries(String schema, String table, SQLQuery queryComment) {
    return buildSpaceTableIndexQueries(schema, table, TableLayout.OLD_LAYOUT)
            .stream()
            .map(q -> addQueryComment(q, queryComment))
            .toList();
  }
  /**
   * @deprecated Please use labels instead. See: {@link SQLQuery#withLabel(String, String)}
   * @param sourceQuery
   * @param queryComment
   * @return
   */
  @Deprecated
  private static SQLQuery addQueryComment(SQLQuery sourceQuery, SQLQuery queryComment) {
    return queryComment != null ? sourceQuery.withQueryFragment("queryComment", queryComment) : sourceQuery;
  }
}
