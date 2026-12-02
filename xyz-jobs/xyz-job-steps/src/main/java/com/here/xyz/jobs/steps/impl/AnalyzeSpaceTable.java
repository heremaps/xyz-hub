/*
 * Copyright (C) 2017-2024 HERE Europe B.V.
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

package com.here.xyz.jobs.steps.impl;

import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.TableState.NEVER_MATERIALIZED;

import com.fasterxml.jackson.annotation.JsonView;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.resources.Load;
import com.here.xyz.jobs.steps.resources.TooManyResourcesClaimed;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.service.Core;
import com.here.xyz.util.web.XyzWebClient.WebClientException;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class AnalyzeSpaceTable extends SpaceBasedStep<AnalyzeSpaceTable> {
  private static final Logger logger = LogManager.getLogger();

  //Whether the last execution started no query, because the space has no table yet
  @JsonView({Internal.class, Static.class})
  private boolean skippedNeverMaterialized = false;

  /**
   * Changes the space's table in a way that is not bound to versions.
   */
  @Override
  public List<Claim> declareClaims() {
    return List.of(Claim.structural(getSpaceId()));
  }

  @Override
  public List<Load> getNeededResources() {
    try {
      return Collections.singletonList(new Load().withResource(db()).withEstimatedVirtualUnits(calculateNeededAcus()));
    }
    catch (WebClientException e) {
      //TODO: log error
      //TODO: is the step failed? Retry later? It could be a retryable error as the prior validation succeeded, depending on the type of HubWebClientException
      throw new RuntimeException(e);
    }
  }

  @Override
  public int getTimeoutSeconds() {
    //TODO: Return an estimation based on the input data size
    return 3600;
  }

  @Override
  public int getEstimatedExecutionSeconds() {
    //TODO: Should be taking around 15 mins max, interpolate linearly by: bytesize of all (relevant) inputs
    return 10;
  }

  @Override
  public String getDescription() {
    return "Analyzes the underlying PostgreSQL table of a space after major changes in the contained data "
        + "to ensure acceptable results of internal statistics calls";
  }

  private int calculateNeededAcus() {
    //TODO: Check max ACUs during tests to find correct interpolation
    return 0;
  }

  @Override
  protected void onAsyncSuccess() throws Exception {
    super.onAsyncSuccess();
    logger.info("[{}] Re-activating the space {}", getGlobalStepId(), getSpaceId());
    hubWebClient().patchSpace(getSpaceId(), Map.of("active", true));
  }

  @Override
  public AsyncExecutionState getExecutionState() throws UnknownStateException {
    if (skippedNeverMaterialized)
      return AsyncExecutionState.SUCCEEDED;
    return super.getExecutionState();
  }

  @Override
  public void execute(boolean resume) {
    logger.info("Analyze table of space " + getSpaceId() + " ...");

    skippedNeverMaterialized = false;
    try {
      //A lazy space without a table has nothing to analyze; the next state check succeeds and onAsyncSuccess() re-activates it
      if (tableStateOrFail(space()) == NEVER_MATERIALIZED) {
        logger.info("[{}] Skipping the analysis of space {}, which has no table yet", getGlobalStepId(), getSpaceId());
        skippedNeverMaterialized = true;
        return;
      }
    }
    catch (WebClientException | TooManyResourcesClaimed e) {
      throw new RuntimeException(e);
    }

    try {
      runReadQueryAsync(buildAnalyseQuery(getSchema(db()), getRootTableName(space())), db(), calculateNeededAcus());
    }
    catch (SQLException | TooManyResourcesClaimed | WebClientException e) {
      //@TODO: ErrorHandling! <- Is it necessary here? Anything that should be catched / transformed?
      logger.warn("Error!",e); //TODO: Can be removed, no need to log here, as the framework will log all exceptions thrown by #execute()
      throw new RuntimeException(e); //TODO: If nothing should be handled here, better rethrow the original exception
    }
  }

  public SQLQuery buildAnalyseQuery(String schema, String table) {
    return new SQLQuery("ANALYSE ${schema}.${table}")
            .withVariable("schema", schema)
            .withVariable("table", table);
  }
}
