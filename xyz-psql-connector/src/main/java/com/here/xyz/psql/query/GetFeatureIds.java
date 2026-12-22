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

import com.here.xyz.connectors.ErrorResponseException;
import com.here.xyz.events.GetFeaturesByIdEvent;
import com.here.xyz.events.SelectiveEvent;
import com.here.xyz.responses.XyzResponse;
import com.here.xyz.util.db.SQLQuery;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collection;
import java.util.HashSet;
import java.util.Set;

/**
 * Queries the effective feature view while projecting only IDs.
 */
public class GetFeatureIds extends GetFeatures<GetFeaturesByIdEvent, GetFeatureIds.FeatureIds> {

  private boolean minVersionCheckEnabled = true;

  public GetFeatureIds(GetFeaturesByIdEvent event) throws SQLException, ErrorResponseException {
    super(event);
  }

  public void setMinVersionCheckEnabled(boolean minVersionCheckEnabled) {
    this.minVersionCheckEnabled = minVersionCheckEnabled;
  }

  @Override
  protected SQLQuery buildFilterWhereClause(GetFeaturesByIdEvent event) {
    return buildIdsFilter(event.getIds(), "ids");
  }

  @Override
  protected Collection<String> idsToGroup(GetFeaturesByIdEvent event) {
    return event.getIds();
  }

  @Override
  protected SQLQuery buildSelectClause(GetFeaturesByIdEvent event, int dataset) {
    return new SQLQuery("id");
  }

  @Override
  protected SQLQuery buildMinVersionFragment(SelectiveEvent event) {
    return minVersionCheckEnabled ? super.buildMinVersionFragment(event) : new SQLQuery("");
  }

  @Override
  public FeatureIds handle(ResultSet rs) throws SQLException {
    Set<String> ids = new HashSet<>();
    while (rs.next())
      ids.add(rs.getString("id"));
    return new FeatureIds(ids);
  }

  public static class FeatureIds extends XyzResponse<FeatureIds> {
    private final Set<String> ids;

    private FeatureIds(Set<String> ids) {
      this.ids = ids;
    }

    public Set<String> getIds() {
      return ids;
    }
  }
}
