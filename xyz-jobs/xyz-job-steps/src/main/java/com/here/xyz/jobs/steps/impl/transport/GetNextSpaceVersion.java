/*
 * Copyright (C) 2017-2025 HERE Europe B.V.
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

import static com.here.xyz.jobs.steps.Step.Visibility.SYSTEM;
import static com.here.xyz.jobs.steps.execution.LambdaBasedStep.ExecutionMode.SYNC;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.STEP_EXECUTE;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.STEP_RESUME;
import static com.here.xyz.util.db.pg.LazySpaceTables.Profile.FULL;

import com.fasterxml.jackson.annotation.JsonView;
import com.here.xyz.jobs.JobClientInfo;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.impl.SpaceBasedStep;
import com.here.xyz.jobs.steps.outputs.CreatedVersion;
import com.here.xyz.jobs.steps.resources.Load;
import com.here.xyz.jobs.steps.resources.TooManyResourcesClaimed;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.service.BaseHttpServerVerticle.ValidationException;
import com.here.xyz.util.web.XyzWebClient;
import java.sql.SQLException;
import java.util.List;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class GetNextSpaceVersion<T extends GetNextSpaceVersion> extends SpaceBasedStep<T> {
  private static final Logger logger = LogManager.getLogger();
  public static final String VERSION = "version";

  //The max version H of the space at submit, -1 if unknown
  @JsonView({Internal.class, Static.class})
  private long maxSpaceVersion = -1;

  {
    setOutputSets(List.of(new OutputSet(VERSION, SYSTEM, true)));
  }

  public long getMaxSpaceVersion() {
    return maxSpaceVersion;
  }

  public void setMaxSpaceVersion(long maxSpaceVersion) {
    this.maxSpaceVersion = maxSpaceVersion;
  }

  public T withMaxSpaceVersion(long maxSpaceVersion) {
    setMaxSpaceVersion(maxSpaceVersion);
    return (T) this;
  }

  /**
   * Loads the max version H of the space, unless it was set already (e.g., by a compiler). Never fails because of that.
   */
  @Override
  public void prepare(String owner, JobClientInfo ownerAuth) throws ValidationException {
    super.prepare(owner, ownerAuth);
    if (maxSpaceVersion < 0)
      maxSpaceVersion = loadMaxSpaceVersionOrUnknown(getSpaceId());
  }

  /**
   * Takes the next version above H, the HEAD at submit: WRITE_ABOVE@H, or STRUCTURAL for a lazy space or a space without history.
   * Subclasses (e.g., {@link CopySpacePre}) stay undeclared unless they override this method themselves.
   */
  @Override
  public List<Claim> declareClaims() {
    try {
      if (isNestedComposite())
        return null;
      if (maxSpaceVersion < 0)
        throw new IllegalStateException("The max version of " + getSpaceId() + " is unknown.");
      return List.of(writeClaim(space(), maxSpaceVersion));
    }
    catch (XyzWebClient.WebClientException e) {
      throw new IllegalStateException("Unable to declare the claims of the version step of " + getSpaceId(), e);
    }
  }

  @Override
  public List<Load> getNeededResources() {
    try {
      Load expectedLoad = new Load()
              .withResource(db())
              .withEstimatedVirtualUnits(0.0);

      logger.info("[{}] getNeededResources {}", getGlobalStepId(), getSpaceId());

      return List.of(expectedLoad);
    }
    catch (XyzWebClient.WebClientException e) {
      //TODO: log error
      //TODO: is the step failed? Retry later? It could be a retryable error as the prior validation succeeded, depending on the type of HubWebClientException
      throw new RuntimeException(e);
    }
  }

  @Override
  public int getTimeoutSeconds() {
    return 120;
  }

  @Override
  public int getEstimatedExecutionSeconds() {
    return 5;
  }

  @Override
  public String getDescription() {
    return "Increment version sequence of space " + getSpaceId();
  }

  @Override
  public ExecutionMode getExecutionMode() {
    return SYNC;
  }

  @Override
  public void execute(boolean resume) throws Exception {
    if (resume)
      infoLog(STEP_RESUME,  "resume was called");
    infoLog(STEP_EXECUTE,  String.format("Fetch next version for %s%s", getSpaceId(), resume ? " - resumed" : "") );
    materializeTablesOrFail(space(), FULL);
    long version = setVersionToNextInSequence();
    //The space has a version now, so its table is no longer lazy
    clearLazyTableFlag(space());
    registerOutputs(List.of(new CreatedVersion().withVersion(version)), VERSION);
  }

  private long setVersionToNextInSequence() throws SQLException, TooManyResourcesClaimed, XyzWebClient.WebClientException {
    //TODO: Remove the following duplicated code by simply re-using GetNextVersion QueryRunner
    String targetSchema = getSchema(db()),
            targetTable = getRootTableName(space());

    SQLQuery incVersionSql = new SQLQuery("SELECT nextval('${schema}.${versionSequenceName}')")
            .withVariable("schema", targetSchema)
            .withVariable("versionSequenceName", targetTable + "_version_seq");

    long newVersion = runReadQuerySync(incVersionSql, db(), 0, rs -> {
      rs.next();
      return rs.getLong(1);
    });

    return newVersion;
  }
}
