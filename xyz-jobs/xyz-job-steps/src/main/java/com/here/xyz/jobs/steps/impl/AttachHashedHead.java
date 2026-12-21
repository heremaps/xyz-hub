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

package com.here.xyz.jobs.steps.impl;

import static com.here.xyz.jobs.steps.impl.transport.tools.ImportQueryBuilder.buildDropImportColumnDefaultsQuery;
import static com.here.xyz.util.db.pg.IndexHelper.buildHeadIndexQueries;
import static com.here.xyz.util.db.pg.IndexHelper.buildLoadMissingLeafIndexesQuery;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.HEAD_TABLE_SUFFIX;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.buildAttachHashedHeadQuery;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.buildSetISequencePastMaxQuery;

import com.fasterxml.jackson.annotation.JsonView;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.execution.StepException;
import com.here.xyz.jobs.steps.inputs.InputFromOutput;
import com.here.xyz.jobs.steps.outputs.HashedHeadIndexPlan;
import com.here.xyz.jobs.steps.resources.Load;
import com.here.xyz.jobs.steps.resources.TooManyResourcesClaimed;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.pg.IndexHelper;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper.HeadLayout;
import com.here.xyz.util.web.XyzWebClient.WebClientException;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Attaches the detached hash-partitioned head of a space table, whose leaves have their indexes (see the step
 * BuildHashedHeadIndexes), to the space table, so the import into an empty layer becomes visible.
 * <p>
 * The step first checks that every leaf has every index of the {@link HashedHeadIndexPlan} it gets as input. Then one asynchronous
 * query, so one transaction, locks the head and its leaves, builds the indexes of the head from those of the leaves without building
 * any index, drops the column defaults of the load, attaches the head and sets the sequence of the column i past the values the load
 * has written.
 * </p>
 */
public class AttachHashedHead extends SpaceBasedStep<AttachHashedHead> {
  private static final Logger logger = LogManager.getLogger();

  //Whether the last execution started no query, because the head was attached already
  @JsonView({Internal.class, Static.class})
  private boolean alreadyAttached = false;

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
      return List.of(new Load().withResource(db()).withEstimatedVirtualUnits(0));
    }
    catch (WebClientException e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  public int getTimeoutSeconds() {
    return 24 * 3600;
  }

  @Override
  public int getEstimatedExecutionSeconds() {
    return 60;
  }

  @Override
  public String getDescription() {
    return "Attaches the hash-partitioned head of space " + getSpaceId();
  }

  @Override
  public AsyncExecutionState getExecutionState() throws UnknownStateException {
    if (alreadyAttached)
      return AsyncExecutionState.SUCCEEDED;
    return super.getExecutionState();
  }

  @Override
  public void execute(boolean resume) throws WebClientException, SQLException, TooManyResourcesClaimed, IOException {
    alreadyAttached = false;
    try {
      HeadLayout layout = loadHeadLayout();
      if (layout.exists() && layout.attached()) {
        logger.info("[{}] The head of space {} is attached already", getGlobalStepId(), getSpaceId());
        alreadyAttached = true;
        return;
      }
      if (!isDetachedHashedHead(layout))
        throw new StepException("The table of space " + getSpaceId() + " has no detached hash-partitioned head to attach: " + layout)
            .withRetryable(false);

      HashedHeadIndexPlan plan = loadIndexPlan();
      String schema = getSchema(db());
      String rootTable = getRootTableName(space());
      List<String> missingIndexes = loadMissingLeafIndexes(schema, rootTable, layout, plan);
      if (!missingIndexes.isEmpty()) {
        //The indexes of the leaves can not be built here, so the import has to start anew
        dropDetachedHashedHead();
        throw new StepException("The leaves of the head of space " + getSpaceId() + " miss the indexes " + missingIndexes)
            .withRetryable(false);
      }

      logger.info("[{}] Attaching the head of space {} with {} leaves ...", getGlobalStepId(), getSpaceId(), layout.leaves().size());
      runWriteQueryAsync(buildAttachQuery(schema, rootTable, layout.leaves(), plan), db(), 0);
    }
    catch (Exception e) {
      StepException transientFailure = toRetryableIfTransient("Unable to attach the head of space " + getSpaceId(), e);
      if (transientFailure != null)
        throw transientFailure;
      throw e;
    }
  }

  /**
   * @return The first index plan of the inputs, which the step BuildHashedHeadIndexes registered
   */
  protected HashedHeadIndexPlan loadIndexPlan() throws IOException {
    try {
      return loadInputs(InputFromOutput.class).stream()
          .map(input -> ((InputFromOutput) input).getDelegate())
          .filter(HashedHeadIndexPlan.class::isInstance)
          .map(HashedHeadIndexPlan.class::cast)
          .findFirst()
          .orElseThrow(() -> new StepException("The step has no index plan of the leaves as input.").withRetryable(false));
    }
    catch (RuntimeException e) {
      //The output of a previous step is read from S3, which wraps an IOException
      if (e.getCause() instanceof IOException ioException)
        throw ioException;
      throw e;
    }
  }

  private List<String> loadMissingLeafIndexes(String schema, String rootTable, HeadLayout layout, HashedHeadIndexPlan plan)
      throws WebClientException, SQLException, TooManyResourcesClaimed {
    List<String> expectedIndexes = layout.leaves().stream()
        .flatMap(leaf -> IndexHelper.leafIndexNames(leaf, plan.systemIndexList(), plan.getOnDemandDatatypes().keySet()).stream())
        .toList();
    return runReadQuerySync(buildLoadMissingLeafIndexesQuery(schema, rootTable, expectedIndexes), db(), 0, rs -> {
      List<String> missingIndexes = new ArrayList<>();
      while (rs.next())
        missingIndexes.add(rs.getString("missing_index"));
      return missingIndexes;
    });
  }

  /**
   * The attach as one query, in this order: the lock of the head and its leaves; the indexes of the head, which attach those of the
   * leaves; the drop of the column defaults of the load; the attach of the head; the sequence of the column i. The statements use the
   * dollar-quote tag {@code $hh$}, so they run inside the wrapping block of the step.
   * <p>
   * The lock comes first, because an autovacuum of a freshly loaded leaf locks the leaf and then its indexes, while the attach of
   * the index of a leaf locks that index and only the later statements lock the leaf itself strongly enough to wait for the
   * autovacuum. In that order the two deadlock. Holding all leaves before any of their indexes, the attach only waits for an
   * autovacuum that holds a leaf, which PostgreSQL then cancels, and an autovacuum skips the leaves the attach holds.
   * </p>
   */
  static SQLQuery buildAttachQuery(String schema, String rootTable, List<String> leaves, HashedHeadIndexPlan plan) {
    List<SQLQuery> queries = new ArrayList<>();
    queries.add(new SQLQuery("LOCK TABLE ${schema}.${headTable} IN ACCESS EXCLUSIVE MODE")
        .withVariable("schema", schema)
        .withVariable("headTable", rootTable + HEAD_TABLE_SUFFIX));
    queries.addAll(buildHeadIndexQueries(schema, rootTable, leaves, plan.systemIndexList(), plan.getOnDemandDatatypes()));
    queries.add(buildDropImportColumnDefaultsQuery(schema, rootTable + HEAD_TABLE_SUFFIX));
    queries.add(buildAttachHashedHeadQuery(schema, rootTable));
    queries.add(buildSetISequencePastMaxQuery(schema, rootTable));
    return SQLQuery.join(queries.stream().map(query -> new SQLQuery(query.withLabelsEnabled(false).toExecutableQueryString())).toList(),
        ";\n");
  }

  /**
   * A failure of the attach is retryable: it is one transaction, which a resume runs again.
   */
  @Override
  protected boolean onAsyncFailure() {
    return true;
  }
}
