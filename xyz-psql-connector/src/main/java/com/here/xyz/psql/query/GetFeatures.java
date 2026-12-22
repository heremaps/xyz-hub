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

import static com.here.xyz.events.ContextAwareEvent.SpaceContext.COMPOSITE_EXTENSION;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.DEFAULT;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.X;
import static com.here.xyz.models.hub.Ref.HEAD;
import static com.here.xyz.psql.DatabaseWriter.ModificationType.DELETE;
import static com.here.xyz.psql.DatabaseWriter.ModificationType.INSERT_HIDE_COMPOSITE;
import static com.here.xyz.psql.DatabaseWriter.ModificationType.UPDATE_HIDE_COMPOSITE;
import static com.here.xyz.responses.XyzError.PAYLOAD_TO_LARGE;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.SCHEMA;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.TABLE;

import com.here.xyz.connectors.ErrorResponseException;
import com.here.xyz.events.ContextAwareEvent;
import com.here.xyz.events.SelectiveEvent;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.psql.DatabaseWriter.ModificationType;
import com.here.xyz.psql.query.helpers.HashLeafIdGroups;
import com.here.xyz.responses.XyzResponse;
import com.here.xyz.util.db.ConnectorParameters;
import com.here.xyz.util.db.ConnectorParameters.TableLayout;
import com.here.xyz.util.db.SQLQuery;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public abstract class GetFeatures<E extends ContextAwareEvent, R extends XyzResponse> extends ExtendedSpace<E, R> {
  protected static final long MAX_RESULT_SIZE = 100 * 1024 * 1024;
  public static final long GEOMETRY_DECIMAL_DIGITS = 8;
  public static final String NO_GEOMETRY = "!geometry";
  public static long MAX_BIGINT = Long.MAX_VALUE;
  private boolean historyEnabled;
  //The group of ids of the arm being built by a grouped read, see #buildQuery(E)
  private List<String> currentIdGroup;
  private int currentIdGroupNo;

  public GetFeatures(E event) throws SQLException, ErrorResponseException {
    super(event);
    setUseReadReplica(true);
    historyEnabled = event.getVersionsToKeep() > 1;
  }

  /**
   * Reads the requested ids of a hash-partitioned head by group, one {@code UNION ALL} arm per leaf that holds any of them, so that
   * each id is looked up in its own leaf only (see {@link HashLeafIdGroups}). Each arm is today's query with every id filter
   * restricted to the ids of its group. The groups are disjoint, and a composite read decides per id, so the arms together return
   * exactly the rows of today's query. Today's query is kept for every other case.
   */
  @Override
  protected SQLQuery buildQuery(E event) throws SQLException, ErrorResponseException {
    List<List<String>> idGroups = groupsIds(event) ? loadIdGroups(event) : null;
    if (idGroups == null)
      return buildSingleQuery(event);

    List<SQLQuery> arms = new ArrayList<>();
    try {
      for (int groupNo = 0; groupNo < idGroups.size(); groupNo++) {
        currentIdGroup = idGroups.get(groupNo);
        currentIdGroupNo = groupNo;
        arms.add(buildSingleQuery(event));
      }
    }
    finally {
      currentIdGroup = null;
    }
    return HashLeafIdGroups.unionAll(arms);
  }

  /**
   * Whether the ids of this read may be grouped: only for a read by ids of today's columns whose rows need no order or limit across
   * all ids.
   */
  private boolean groupsIds(E event) {
    return getTableLayout() == TableLayout.OLD_LAYOUT
        && idsToGroup(event) != null
        && buildOuterOrderByFragment(event).isEmpty()
        && buildLimitFragment(event).text().isEmpty();
  }

  /**
   * @return The ids to group by hash partition, or null if this read does not filter by {@link #buildIdsFilter(Collection, String)}
   *  only
   */
  protected Collection<String> idsToGroup(E event) {
    return null;
  }

  /**
   * @return The ids of {@link #idsToGroup(ContextAwareEvent)} grouped by the leaf of the head of the space's table, or null to keep
   *  one filter over all ids
   */
  protected List<List<String>> loadIdGroups(E event) {
    return HashLeafIdGroups.load(getDataSourceProvider(), isUseReadReplica(), getSchema(), getDefaultTable(event), idsToGroup(event));
  }

  private SQLQuery buildSingleQuery(E event) throws SQLException, ErrorResponseException {
    SQLQuery filterWhereClause = buildFilterWhereClause(event);

    SQLQuery query;
    if (isCompositeQuery(event)) {
      int dataset = compositeDatasetNo(event, CompositeDataset.EXTENSION);
      SQLQuery versionCheckFragment = buildVersionCheckFragment(event);
      SQLQuery compositionFilter = buildCompositionFilter(event, false,
          buildIdComparisonFragment(event, "a.", versionCheckFragment, false));
      boolean limitEachDataset = limitsEachDataset(event);
      boolean is2Level = is2LevelExtendedSpace(event);

      query = new SQLQuery(
          "SELECT * FROM (SELECT * FROM ("
          + "     (SELECT ${{selectClause}} FROM ${schema}.${table} e WHERE ${{filters}} ${{versionCheck}}"
          + "       ${{orderBy}} ${{limitExtension}})"
          + "   ${{unionAll}} "
          + "     (SELECT * FROM (${{baseQuery}}) a"
          + "       ${{compositionFilter}} ${{limitBase}})"
          + ") limitQuery ${{limitOrderBy}} ${{limit}}) orderQuery ${{outerOrderBy}}")
          .withQueryFragment("selectClause", buildSelectClause(event, dataset))
          .withQueryFragment("filters", buildFiltersFragment(event, true, filterWhereClause, dataset))
          .withQueryFragment("orderBy", buildOrderByFragment(event))
          .withQueryFragment("versionCheck", versionCheckFragment)
          .withQueryFragment("unionAll", event.getContext() == COMPOSITE_EXTENSION ? "UNION DISTINCT" : "UNION ALL")
          .withQueryFragment("compositionFilter", compositionFilter)
          .withQueryFragment("limitExtension", limitEachDataset ? buildLimitFragment(event) : new SQLQuery(""))
          //The base of a 2-level extension consists of two datasets, which are limited each on its own
          .withQueryFragment("limitBase", limitEachDataset && !is2Level ? buildDatasetLimitFragment(event) : new SQLQuery(""))
          .withQueryFragment("limitOrderBy", limitEachDataset ? buildOuterOrderByFragment(event) : "")
          .withQueryFragment("baseQuery", !is2Level
              ? build1LevelBaseQuery(event, filterWhereClause) //1-level extension
              : build2LevelBaseQuery(event, filterWhereClause, limitEachDataset ? compositionFilter : null)); //2-level extension
    }
    else {
      query = new SQLQuery(
          "SELECT ${{selectClause}} FROM ${schema}.${table} WHERE ${{filters}} ${{versionCheck}} ${{outerOrderBy}} ${{limit}}")
          .withQueryFragment("selectClause", buildSelectClause(event, 0))
          .withQueryFragment("filters", buildFiltersFragment(event, false, filterWhereClause, 0))
          .withQueryFragment("versionCheck", buildVersionCheckFragment(event));
    }

    return query
        .withVariable(SCHEMA, getSchema())
        .withVariable(TABLE, getDefaultTable(event))
        .withQueryFragment("outerOrderBy", buildOuterOrderByFragment(event))
        .withQueryFragment("limit", buildLimitFragment(event));
  }

  protected SQLQuery buildCompositionFilter(E event, boolean isL2, SQLQuery idComparisonFragment) {
    if (event instanceof SelectiveEvent selectiveEvent && selectiveEvent.getRef().isAllVersions()
        //Keep the composition filter for a bound intermediate dataset.
        && (!isL2 || !isBoundIntermediate(event)))
      return new SQLQuery("");

    String tableVariable = isL2 ? "intermediateExtensionTable" : "table";
    return new SQLQuery("WHERE ${{exists}} exists(SELECT 1 FROM ${schema}.${" + tableVariable + "} WHERE ${{idComparison}})")
        .withQueryFragment("exists", (event.getContext() == COMPOSITE_EXTENSION || event.getContext() == X) && !isL2 ? "" : "NOT")
        .withQueryFragment("idComparison", idComparisonFragment);
  }

  /**
   * Returns whether the selected base dataset is fixed to a configured version.
   * The extension dataset itself is never bound.
   * In a two-level composite, the outer extension version binds the intermediate dataset,
   * while the intermediate extension version binds the root dataset.
   */
  protected boolean isBoundDataset(E event, boolean isExtension, int dataset) {
    if (isExtension || !isCompositeQuery(event))
      return false;

    if (dataset == compositeDatasetNo(event, CompositeDataset.SUPER))
      return (is2LevelExtendedSpace(event) ? getIntermediateBaseVersion(event) : getBaseVersion(event)).isPresent();

    return is2LevelExtendedSpace(event)
        && dataset == compositeDatasetNo(event, CompositeDataset.INTERMEDIATE)
        && getBaseVersion(event).isPresent();
  }

  /**
   * Returns whether the intermediate dataset of a two-level composite is fixed to a configured version.
   */
  protected boolean isBoundIntermediate(E event) {
    return isBoundDataset(event, false, compositeDatasetNo(event, CompositeDataset.INTERMEDIATE));
  }

  protected SQLQuery buildFiltersFragment(E event, boolean isExtension, SQLQuery filterWhereClause, int dataset) {
    return new SQLQuery("${{filterWhereClause}} ${{authorCheck}} ${{deletedCheck}}")
        .withQueryFragment("filterWhereClause", filterWhereClause)
        .withQueryFragment("authorCheck", buildAuthorCheckFragment(event))
        .withQueryFragment("deletedCheck", buildDeletionCheckFragment(event, isExtension));
  }

  protected SQLQuery buildFilterWhereClause(E event) {
    return new SQLQuery("TRUE");
  }

  /**
   * Builds an ID filter with a caller-specific parameter name to avoid collisions in composed queries.
   */
  protected SQLQuery buildIdsFilter(Collection<String> ids, String parameterName) {
    if (currentIdGroup != null) {
      //An arm of a grouped read: only the requested ids of the arm's group, one parameter name per arm
      Set<String> requested = ids instanceof Set<String> idSet ? idSet : new HashSet<>(ids);
      return HashLeafIdGroups.buildIdListFilter(currentIdGroup.stream().filter(requested::contains).toList(),
          parameterName + "_g" + currentIdGroupNo);
    }

    return new SQLQuery("id = ANY(#{" + parameterName + "})")
        .withNamedParameter(parameterName, ids.toArray(new String[0]));
  }

  protected SQLQuery buildSelectClause(E event, int dataset) {
    SQLQuery jsonDataWithVersion = new SQLQuery("jsonb_set(${{innerJsonData}}, '{properties, @ns:com:here:xyz, version}', to_jsonb(${{featureVersion}})) AS jsondata")
        .withQueryFragment("innerJsonData", buildJsonDataFragment(event))
        .withQueryFragment("featureVersion", isCompositeQuery(event) ? getFeatureVersion(event, dataset) : "version");


    if(getTableLayout().equals(ConnectorParameters.TableLayout.NEW_LAYOUT)) {
      jsonDataWithVersion = new SQLQuery("author, ${{innerJsonData}} AS jsondata")
              .withQueryFragment("innerJsonData", buildJsonDataFragment(event));
    }

    return new SQLQuery("id, ${{version}}, ${{jsonData}}, ${{geo}}, ${{dataset}}")
        .withQueryFragment("jsonData", jsonDataWithVersion)
        .withQueryFragment("geo", buildGeoFragment(event))
        .withQueryFragment("dataset", new SQLQuery("${{datasetNo}} AS dataset")
        .withQueryFragment("datasetNo", "" + dataset))
        .withQueryFragment("version", new SQLQuery("${{featureVersion}} AS version")
            .withQueryFragment("featureVersion", isCompositeQuery(event) ? getFeatureVersion(event, dataset) : "version"));
  }

  private SQLQuery buildVersionCheckFragment(E event) {
    Ref ref = event.getRef();

    if (!(event instanceof SelectiveEvent selectiveEvent))
      return new SQLQuery("");

    return new SQLQuery("${{versionComparison}} ${{nextVersion}} ${{minVersion}}")
        .withQueryFragment("versionComparison", buildVersionComparison(selectiveEvent, ref))
        .withQueryFragment("nextVersion", buildNextVersionFragment(ref, event.getVersionsToKeep() > 1, "requestedVersion"))
        .withQueryFragment("minVersion", buildMinVersionFragment(selectiveEvent));
  }

  private SQLQuery buildVersionComparison(SelectiveEvent event, Ref ref) {
    if (event.getVersionsToKeep() == 1 || ref.isAllVersions() || ref.isHead())
      return new SQLQuery("");

    if (ref.isRange())
      return new SQLQuery("AND version > ${{startVersion}}::BIGINT ${{endVersionCheck}}")
          .withQueryFragment("startVersion", "" + ref.getStart().getVersion()) //TODO: That's a workaround for a minor bug in SQLQuery
          .withQueryFragment("endVersionCheck", ref.getEnd().isHead()
              ? new SQLQuery("")
              : new SQLQuery("AND version <= ${{endVersion}}::BIGINT")
                  .withQueryFragment("endVersion", "" + ref.getEnd().getVersion())); //TODO: That's a workaround for a minor bug in SQLQuery

    return new SQLQuery("AND version <= ${{requestedVersion}}::BIGINT")
        .withQueryFragment("requestedVersion", "" + ref.getVersion()); //TODO: That's a workaround for a minor bug in SQLQuery
  }

  protected SQLQuery buildNextVersionFragment(Ref ref, boolean historyEnabled, String versionParamName) {
    if (!historyEnabled || ref.isAllVersions())
      return new SQLQuery("");

    boolean maxVersionIsHead = ref.isHead() || ref.isRange() && ref.getEnd().isHead();
    long maxVersion = maxVersionIsHead ? MAX_BIGINT : ref.isRange() ? ref.getEnd().getVersion() : ref.getVersion();

    return new SQLQuery("AND next_version ${{op}} ${{" + versionParamName + "}}::BIGINT")
        .withQueryFragment("op", maxVersionIsHead ? "=" : ">")
        .withQueryFragment(versionParamName, "" + maxVersion); //TODO: That's a workaround for a minor bug in SQLQuery
  }

  private SQLQuery buildBaseVersionCheckFragment(String versionParamName) {
    /*
    Always assume HEAD version for base spaces and also assume history to be enabled,
    because from the even we don't know whether it is enabled or not.
     */
    return buildNextVersionFragment(new Ref(HEAD), true, versionParamName);
  }

  protected SQLQuery buildMinVersionFragment(SelectiveEvent event) {
    Ref ref = event.getRef();
    boolean isHeadOrAllVersions = ref.isHead() || ref.isAllVersions() || ref.isRange() && ref.getEnd().isHead();
    long requestedVersion = isHeadOrAllVersions ? Long.MAX_VALUE : ref.isRange() ? ref.getEnd().getVersion() : ref.getVersion();

    if (event.getVersionsToKeep() > 1) {
      return new SQLQuery("AND greatest(#{minVersion}, (SELECT max(version) - #{versionsToKeep} FROM ${schema}.${table})) <= ${{requestedVersion}}")
          .withNamedParameter("versionsToKeep", event.getVersionsToKeep())
          .withNamedParameter("minVersion", event.getMinVersion())
          .withQueryFragment("requestedVersion", requestedVersion + "::BIGINT"); //TODO: That's a workaround for a minor bug in SQLQuery
    }

    return isHeadOrAllVersions || ref.isRange() ? new SQLQuery("") : new SQLQuery("AND ${{requestedVersion}} = (SELECT max(version) AS HEAD FROM ${schema}.${table})")
        .withQueryFragment("requestedVersion", requestedVersion + "::BIGINT");
  }

  private SQLQuery buildAuthorCheckFragment(E event) {
    if (!(event instanceof SelectiveEvent selectiveEvent) || selectiveEvent.getAuthor() == null)
      return new SQLQuery("");

    return new SQLQuery(" AND author = #{author}")
        .withNamedParameter("author", selectiveEvent.getAuthor());
  }

  private SQLQuery build1LevelBaseQuery(E event, SQLQuery filterWhereClause) {
    SQLQuery versionCheck = (is2LevelExtendedSpace(event) ? getIntermediateBaseVersion(event) : getBaseVersion(event))
            .map(this::buildCompositeBaseVersionCheckFragment)
            .orElse(buildBaseVersionCheckFragment("base1Version"));

    int dataset = compositeDatasetNo(event, CompositeDataset.SUPER);
    return new SQLQuery("SELECT ${{selectClause}} FROM ${schema}.${extendedTable} WHERE ${{filters}} ${{versionCheck}} ${{orderBy}}")
        .withVariable("extendedTable", getExtendedTable(event))
        .withQueryFragment("selectClause", buildSelectClause(event, dataset))
        .withQueryFragment("filters", buildFiltersFragment(event, false, filterWhereClause, dataset)) //NOTE: We know that the base space is not an extended one
        .withQueryFragment("versionCheck", versionCheck)
        .withQueryFragment("orderBy", buildOrderByFragment(event));
  }

  /**
   * @param extensionCompositionFilter If set, each dataset is filtered by it and limited on its own,
   *     see {@link #limitsEachDataset(ContextAwareEvent)}
   */
  private SQLQuery build2LevelBaseQuery(E event, SQLQuery filterWhereClause, SQLQuery extensionCompositionFilter) {
    SQLQuery versionCheckFragment = getBaseVersion(event)
            .map(this::buildCompositeBaseVersionCheckFragment)
            .orElse(buildBaseVersionCheckFragment("base2Version"));

    int dataset = compositeDatasetNo(event, CompositeDataset.INTERMEDIATE);
    SQLQuery intermediateQuery = new SQLQuery("SELECT ${{selectClause}}"
        + "  FROM ${schema}.${intermediateExtensionTable} WHERE ${{filters}} ${{versionCheck}} ${{orderBy}}")
        .withQueryFragment("selectClause", buildSelectClause(event, dataset))
        .withQueryFragment("filters", buildFiltersFragment(event, false, filterWhereClause, dataset)) //NOTE: We know that the intermediate space is an extended one
        .withQueryFragment("versionCheck", versionCheckFragment)
        .withQueryFragment("orderBy", buildOrderByFragment(event));
    SQLQuery rootQuery = new SQLQuery("SELECT * FROM (${{baseQuery}}) b"
        + "    ${{compositionFilter}}")
        .withQueryFragment("baseQuery", build1LevelBaseQuery(event, filterWhereClause))
        .withQueryFragment("compositionFilter", buildCompositionFilter(event, true, buildIdComparisonFragment(event, "b.", versionCheckFragment, isBoundIntermediate(event))));

    return new SQLQuery("(${{intermediateQuery}}) UNION ALL (${{rootQuery}})")
        .withVariable("intermediateExtensionTable", getIntermediateTable(event))
        .withQueryFragment("intermediateQuery", extensionCompositionFilter == null ? intermediateQuery
            : buildLimitedDatasetQuery(event, intermediateQuery, extensionCompositionFilter))
        .withQueryFragment("rootQuery", extensionCompositionFilter == null ? rootQuery
            : buildLimitedDatasetQuery(event, rootQuery, extensionCompositionFilter));
  }

  /**
   * Filters the rows of one dataset by the composition filter of the extension and limits them.
   */
  private SQLQuery buildLimitedDatasetQuery(E event, SQLQuery datasetQuery, SQLQuery extensionCompositionFilter) {
    return new SQLQuery("SELECT * FROM (${{datasetQuery}}) a ${{compositionFilter}} ${{datasetLimit}}")
        .withQueryFragment("datasetQuery", datasetQuery)
        .withQueryFragment("compositionFilter", extensionCompositionFilter)
        .withQueryFragment("datasetLimit", buildDatasetLimitFragment(event));
  }

  /**
   * Limits the rows of one dataset in the order of {@link #buildOrderByFragment(ContextAwareEvent)}.
   */
  private SQLQuery buildDatasetLimitFragment(E event) {
    return new SQLQuery("${{orderBy}} ${{limit}}")
        .withQueryFragment("orderBy", buildOrderByFragment(event))
        .withQueryFragment("limit", buildLimitFragment(event));
  }

  /**
   * Selects rows active at the configured physical base-space version.
   */
  protected SQLQuery buildCompositeBaseVersionCheckFragment(long baseVersion) {
    return new SQLQuery("AND version <= ${{baseVersion}}::BIGINT AND next_version > ${{baseVersion}}::BIGINT")
        .withQueryFragment("baseVersion", "" + baseVersion);
  }

  private SQLQuery buildIdComparisonFragment(E event, String prefix, SQLQuery versionCheckFragment, boolean boundIntermediate) {
    boolean filterByVersion = event instanceof SelectiveEvent || boundIntermediate;
    return new SQLQuery("id = " + prefix + "id"
        + (filterByVersion ? " ${{versionCheck}} ${{deletionInclusionFragment}}" : ""))
        .withQueryFragment("versionCheck", versionCheckFragment)
        .withQueryFragment("deletionInclusionFragment", event.getContext() == X ? "AND operation = 'D'" : "AND operation != 'D'");
  }

  private SQLQuery buildDeletionCheckFragment(E event, boolean isExtension) {
    if (isExtension && event.getContext() == X)
      return buildContextXDeletionCheckFragment(event);

    if (!historyEnabled && !isExtension
        || event instanceof SelectiveEvent selectiveEvent && selectiveEvent.getRef().isRange())
      return new SQLQuery("");

    String operationsParamName = "operationsToFilterOut" + (isExtension ? "Extension" : ""); //TODO: That's a workaround for a minor bug in SQLQuery
    return new SQLQuery(" AND operation NOT IN (SELECT unnest(#{" + operationsParamName + "}::CHAR[]))")
        .withNamedParameter(operationsParamName, Arrays.stream(isExtension
            ? new ModificationType[]{DELETE, INSERT_HIDE_COMPOSITE, UPDATE_HIDE_COMPOSITE}
            : new ModificationType[]{DELETE}).map(ModificationType::toString).toArray(String[]::new));
  }

  private SQLQuery buildContextXDeletionCheckFragment(E event) {
    return new SQLQuery("""
        AND NOT (
          operation = 'D'
          AND EXISTS (
            SELECT 1
            FROM ${schema}.${extendedTable}
            WHERE id = e.id
          )
        )
        """)
        .withVariable("extendedTable", getExtendedTable(event));
  }

  protected SQLQuery buildLimitFragment(E event) {
    return new SQLQuery("");
  }

  protected boolean isCompositeQuery(E event) {
    return isExtendedSpace(event) && (event.getContext() == DEFAULT || event.getContext() == COMPOSITE_EXTENSION || event.getContext() == X);
  }

  /**
   * The default handler for the most results.
   *
   * @param rs The result set.
   * @return The generated feature collection from the result set.
   * @throws SQLException When any unexpected error happened.
   */
  @Override
  public R handle(ResultSet rs) throws SQLException {
    LazyParsableFeatureCollection fc = new LazyParsableFeatureCollection();

    while (rs.next()) {
      try {
        fc.addFeature(content -> handleFeature(rs, content));
      }
      catch (ErrorResponseException e) {
        //TODO: Throw ErrorResponseException instead
        return (R) e.getErrorResponse();
      }
    }

    return (R) fc.build();
  }

  protected void handleFeature(ResultSet rs, StringBuilder result) throws SQLException {
    String geom = rs.getString("geo");
    if(getTableLayout().equals(ConnectorParameters.TableLayout.OLD_LAYOUT))
      result.append(rs.getString("jsondata"));
    else if(getTableLayout().equals(ConnectorParameters.TableLayout.NEW_LAYOUT))
      result.append(injectValuesIntoNameSpace(rs.getString("jsondata"), rs.getLong("version"), rs.getString("author")));
    result.setLength(result.length() - 1);
    result.append(",\"geometry\":");
    result.append(geom == null ? "null" : geom);
    result.append("}");
  }

  private String injectValuesIntoNameSpace(String jsonData, long version, String author) {
    String namespacePattern = "(\"@ns:com:here:xyz\"\\s*:\\s*\\{)";
    //The NS always contains the updatedAt property, so we need a trailing comma.
    String versionAuthor = "$1\"version\":" + version + ",\"author\":\"" + author + "\",";

    return jsonData.replaceAll(namespacePattern, versionAuthor);
  }

  /**
   * The size at which accumulating more features is pointless. {@link #MAX_RESULT_SIZE} is a fixed
   * 100 MiB, but the response is rejected further up at MAX_UNCOMPRESSED_RESPONSE_SIZE, so building
   * past the smaller of the two only produces work that is thrown away.
   */
  private static long effectiveResultSizeLimit() {
    String configured = System.getenv("MAX_UNCOMPRESSED_RESPONSE_SIZE");
    if (configured == null || configured.isBlank())
      return MAX_RESULT_SIZE;
    try {
      long limit = Long.parseLong(configured.trim());
      return limit > 0 ? Math.min(limit, MAX_RESULT_SIZE) : MAX_RESULT_SIZE;
    }
    catch (NumberFormatException e) {
      return MAX_RESULT_SIZE;
    }
  }

  protected static class LazyParsableFeatureCollection {
    public static final String PREFIX = "[";
    public static final String SUFFIX = "]";

    private final long resultSizeLimit = effectiveResultSizeLimit();
    private StringBuilder content = new StringBuilder().append(PREFIX);

    public void addFeature(FeatureAppender featureAppender) throws ErrorResponseException, SQLException {
      featureAppender.appendFeature(content);

      if( content.length() > PREFIX.length() && content.charAt(content.length() - 1) != ',' ) //prevent inserting additionals ',' in case featureAppender.appendFeature(content) does nop
       content = content.append(",");

      if (content.length() > resultSizeLimit)
        throw new ErrorResponseException(PAYLOAD_TO_LARGE, "Maximum response char limit of " + resultSizeLimit + " reached");
    }

    public FeatureCollection build() {
      final FeatureCollection featureCollection = new FeatureCollection();

      if (content.length() > PREFIX.length() && content.charAt(content.length() - 1) == ',' )
       content.setLength(content.length() - 1); //Removes the last extra comma

      featureCollection._setFeatures(content.append(SUFFIX).toString());
      return featureCollection;
    }

    @FunctionalInterface
    interface FeatureAppender {
      void appendFeature(StringBuilder content) throws ErrorResponseException, SQLException;
    }
  }

  protected SQLQuery buildJsonDataFragment(E event) {
    SQLQuery jsonData;

    if (!(event instanceof SelectiveEvent selectiveEvent) || selectiveEvent.getSelection() == null)
      jsonData = new SQLQuery("jsondata");
    else {
      Set<String> selection = new HashSet<>(selectiveEvent.getSelection());
      selection.remove(NO_GEOMETRY);
      selection.add("type");

      jsonData = selection.isEmpty() ? new SQLQuery("jsondata") : new SQLQuery("(SELECT "
          + "CASE WHEN projected::JSONB->'properties' IS NOT NULL THEN projected::JSONB "
          + "ELSE jsonb_set(projected::JSONB, '{properties}', '{}'::jsonb) "
          + "END "
          + "FROM prj_build(#{selection}, jsondata::TEXT) AS projected)")
          .withNamedParameter("selection", selection.toArray(new String[0]));
    }
    return jsonData;
  }

  private String getFeatureVersion(E event, int dataset) {
    int topLevelDataset = compositeDatasetNo(event, CompositeDataset.EXTENSION);
    /*
    NOTE: From the perspective of a composite layer (requested with context = DEFAULT),
    the extended dataset(s) always have version = 0, because at the beginning the extension itself *is empty* and
    this *empty version (aka version 0)* is simply not empty but contains the whole HEAD
    of the dataset being extended (e.g., INTERMEDIATE and / or SUPER dataset).
     */
    return dataset < topLevelDataset ? "0" : "version";
  }

  protected String buildOuterOrderByFragment(ContextAwareEvent event) {
    return buildOrderByFragment(event);
  }

  /**
   * Whether the limit of a composite query takes the first rows in the order of {@link #buildOuterOrderByFragment(ContextAwareEvent)}
   * instead of any rows. Then each dataset is filtered completely, ordered by {@link #buildOrderByFragment(ContextAwareEvent)} and
   * limited on its own first, so that the database does not have to sort all rows of the composite.
   */
  protected boolean limitsEachDataset(E event) {
    return false;
  }

  protected String buildOrderByFragment(ContextAwareEvent event) {
    if (!(event instanceof SelectiveEvent selectiveEvent))
      return "";
    return selectiveEvent.getRef().isAllVersions() ? "ORDER BY version" : "";
  }

  private boolean selectNoGeometry(E event) {
    return event instanceof SelectiveEvent selectiveEvent
        && selectiveEvent.getSelection() != null
        && !selectiveEvent.getSelection().isEmpty()
        && selectiveEvent.getSelection().contains(NO_GEOMETRY);
  }

  protected SQLQuery buildGeoFragment(E event) {
    if (selectNoGeometry(event))
      return new SQLQuery("NULL::GEOMETRY AS geo");

    return new SQLQuery("${{geoExpression}} AS geo")
        .withQueryFragment("geoExpression", buildGeoJsonExpression(event));
  }

  protected SQLQuery buildGeoJsonExpression(E event) {
    //xyz_as_geojson replaces a per-row REGEXP_REPLACE that also missed Infinity; see ext.sql.
    return new SQLQuery("xyz_as_geojson(${{rawGeoExpression}}, ${{precision}})")
          .withQueryFragment("rawGeoExpression", buildRawGeoExpression(event))
          .withQueryFragment("precision", "" + GetFeatures.GEOMETRY_DECIMAL_DIGITS);
  }

  protected SQLQuery buildRawGeoExpression(E event) {
    boolean isForce2D = event instanceof SelectiveEvent selectiveEvent ? selectiveEvent.isForce2D() : false;
    return new SQLQuery((isForce2D ? "ST_Force2D" : "ST_Force3D") + "(geo)");
  }

  protected enum CompositeDataset {
    EXTENSION,
    INTERMEDIATE,
    SUPER
  }

  protected int compositeDatasetNo(E event, CompositeDataset dataset) {
    return switch (dataset) {
      case EXTENSION -> !isCompositeQuery(event) ? 0 :  is2LevelExtendedSpace(event) ? 2 : isExtendedSpace(event) ? 1 : 0;
      case INTERMEDIATE -> 1;
      case SUPER -> 0;
    };
  }
}
