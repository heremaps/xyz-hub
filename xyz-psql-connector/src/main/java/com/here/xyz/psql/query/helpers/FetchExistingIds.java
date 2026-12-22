/*
 * Copyright (C) 2017-2022 HERE Europe B.V.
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

package com.here.xyz.psql.query.helpers;

import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.SCHEMA;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.TABLE;

import com.here.xyz.connectors.ErrorResponseException;
import com.here.xyz.psql.QueryRunner;
import com.here.xyz.psql.query.helpers.FetchExistingIds.FetchIdsInput;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

public class FetchExistingIds extends QueryRunner<FetchIdsInput, List<String>> {

  public FetchExistingIds(FetchIdsInput input) throws SQLException, ErrorResponseException {
    super(input);
  }

  /**
   * On a hash-partitioned head, one {@code UNION ALL} arm per group of {@link HashLeafIdGroups}, so that each id is looked up in its
   * own leaf only.
   */
  @Override
  protected SQLQuery buildQuery(FetchIdsInput input) throws SQLException, ErrorResponseException {
    List<List<String>> idGroups = loadIdGroups(input);
    if (idGroups == null)
      return new SQLQuery("SELECT id FROM ${schema}.${table} WHERE id = ANY(#{ids})")
          .withVariable(SCHEMA, getSchema())
          .withVariable(TABLE, input.targetTable)
          .withNamedParameter("ids", input.idsToFetch.toArray(new String[0]));

    List<SQLQuery> arms = new ArrayList<>();
    for (List<String> group : idGroups)
      arms.add(new SQLQuery("SELECT id FROM ${schema}.${table} WHERE ${{ids}}")
          .withVariable(SCHEMA, getSchema())
          .withVariable(TABLE, input.targetTable)
          .withQueryFragment("ids", HashLeafIdGroups.buildIdListFilter(group, "ids_g" + arms.size())));
    return HashLeafIdGroups.unionAll(arms);
  }

  /**
   * @return The ids to fetch grouped by the leaf of the head of the target table, or null to keep one filter over all ids
   */
  protected List<List<String>> loadIdGroups(FetchIdsInput input) {
    return HashLeafIdGroups.load(getDataSourceProvider(), isUseReadReplica(), getSchema(), input.targetTable, input.idsToFetch);
  }

  @Override
  public List<String> handle(ResultSet rs) throws SQLException {
    final ArrayList<String> result = new ArrayList<>();
    while (rs.next())
      result.add(rs.getString("id"));
    return result;
  }

  public static class FetchIdsInput {
    public FetchIdsInput(String targetTable, Collection<String> idsToFetch) {
      this.targetTable = targetTable;
      this.idsToFetch = idsToFetch;
    }
    String targetTable;
    Collection<String> idsToFetch;
  }
}
