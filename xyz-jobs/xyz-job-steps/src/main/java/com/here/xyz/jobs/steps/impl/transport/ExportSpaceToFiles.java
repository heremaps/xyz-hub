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

import static com.here.xyz.FeatureChange.Operation;
import static com.here.xyz.FeatureChange.Operation.DELETE;
import static com.here.xyz.FeatureChange.Operation.INSERT;
import static com.here.xyz.FeatureChange.Operation.UPDATE;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.DEFAULT;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.EXTENSION;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.SUPER;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.X;
import static com.here.xyz.jobs.steps.Step.Visibility.SYSTEM;
import static com.here.xyz.jobs.steps.Step.Visibility.USER;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.JOB_EXECUTOR;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.JOB_VALIDATE;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.STEP_EXECUTE;
import static com.here.xyz.jobs.steps.impl.SpaceBasedStep.LogPhase.STEP_ON_ASYNC_SUCCESS;
import static com.here.xyz.jobs.steps.impl.transport.ExportSpaceToFiles.PatchOutputType.CONSISTENT;
import static com.here.xyz.jobs.steps.impl.transport.ExportSpaceToFiles.PatchOutputType.LEGACY;
import static com.here.xyz.psql.query.IterateChangesetsBuilder.IterateChangesetsInput;

import com.fasterxml.jackson.annotation.JsonView;
import com.here.xyz.events.ContextAwareEvent.SpaceContext;
import com.here.xyz.events.PropertiesQuery;
import com.here.xyz.jobs.steps.StepExecution;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.execution.StepException;
import com.here.xyz.jobs.steps.execution.db.Database;
import com.here.xyz.jobs.steps.impl.tools.ResourceAndTimeCalculator;
import com.here.xyz.jobs.steps.impl.transport.tasks.inputs.ExportInput;
import com.here.xyz.jobs.steps.impl.transport.tasks.outputs.ExportOutput;
import com.here.xyz.jobs.steps.impl.transport.tools.ExportQueryBuilder;
import com.here.xyz.jobs.steps.outputs.DownloadUrl;
import com.here.xyz.jobs.steps.outputs.FeatureStatistics;
import com.here.xyz.jobs.steps.resources.IOResource;
import com.here.xyz.jobs.steps.resources.Load;
import com.here.xyz.jobs.steps.resources.TooManyResourcesClaimed;
import com.here.xyz.models.filters.SpatialFilter;
import com.here.xyz.models.geojson.exceptions.InvalidGeometryException;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.models.hub.Space;
import com.here.xyz.psql.query.GetFeaturesByGeometryBuilder;
import com.here.xyz.psql.query.GetFeaturesByGeometryBuilder.GetFeaturesByGeometryInput;
import com.here.xyz.psql.query.IterateChangesetsBuilder;
import com.here.xyz.psql.query.QueryBuilder.QueryBuildingException;
import com.here.xyz.responses.StatisticsResponse;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.geo.GeoTools;
import com.here.xyz.util.geo.GeometryValidator;
import com.here.xyz.util.service.BaseHttpServerVerticle.ValidationException;
import com.here.xyz.util.web.XyzWebClient.WebClientException;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import javax.xml.crypto.dsig.TransformException;
import org.geotools.api.referencing.FactoryException;
import org.locationtech.jts.geom.Geometry;

/**
 * The {@code ExportSpaceToFiles} class represents a step in a data processing workflow that exports data
 * from a specified space to files. This step supports spatial and property-based filtering of the exported data.
 *
 * <p>Key features of this class include:
 * <ul>
 *   <li>Supports spatial filtering to define export areas within allowed constraints.</li>
 *   <li>Allows property-based filtering to refine exported data.</li>
 *   <li>Ensures validation of spatial filters and version references.</li>
 *   <li>Handles exporting data using an AWS RDS export plugin.</li>
 *   <li>Computes estimated execution time based on data volume.</li>
 *   <li>Manages parallel execution for efficient data export.</li>
 * </ul>
 * </p>
 *
 * <p>This step produces outputs of type {@link FeatureStatistics} and {@link DownloadUrl}.</p>
 */
public class ExportSpaceToFiles extends TaskedSpaceBasedStep<ExportSpaceToFiles, ExportInput, ExportOutput> {
  private ExportQueryBuilder exportQueryBuilder;

  public static final String STATISTICS = "statistics";
  public static final String EXPORTED_DATA = "exportedData";

  //Defines how many features a source layer need to have to start parallelization.
  private static final int PARALLELIZATION_MIN_THRESHOLD = 100_000;
  //Defines how many threads are getting used
  private static final int PARALLELIZATION_THREAD_COUNT = 8;

  //Defines how large the area of a defined spatialFilter can be
  //If a point is defined - the maximum radius can be 17898 meters
  private static final int MAX_ALLOWED_SPATIAL_FILTER_AREA_IN_SQUARE_KM = 1_000;
  //Currently only used if there is no filter set
  private static final long MAX_TASK_COUNT = 1_000;
  private static final long MAX_BYTES_PER_TASK = 200L * 1024 * 1024; // 200MB in bytes
  private static final double ESTIMATED_SPATIAL_FILTERED_PEAK_ACUS = 0.05;
  protected static final int ESTIMATED_SPATIAL_FILTERED_IO_BYTES = 100 * 1024 * 1024;

  @JsonView({Internal.class, Static.class})
  private int estimatedSeconds = -1;

  @JsonView({Internal.class, Static.class})
  protected boolean squashedData = true;
  @JsonView({Internal.class, Static.class})
  protected PatchOutputType outputType = LEGACY;

  @JsonView({Internal.class, Static.class})
  protected SpatialFilter spatialFilter;
  @JsonView({Internal.class, Static.class})
  protected PropertiesQuery propertyFilter;

  @JsonView({Internal.class, Static.class})
  private long minI = -1;
  @JsonView({Internal.class, Static.class})
  private long maxI = -1;
  @JsonView({Internal.class, Static.class})
  protected boolean restrictExtendOfSpatialFilter = true;

  @JsonView({Internal.class, Static.class})
  protected Ref providedVersionRef;

  public void setProvidedVersionRef(Ref providedVersionRef) {
    this.providedVersionRef = providedVersionRef;
  }

  public Ref getProvidedVersionRef() {
    return this.providedVersionRef;
  }

  public ExportSpaceToFiles withProvidedVersionRef(Ref providedVersionRef) {
    setProvidedVersionRef(providedVersionRef);
    return this;
  }

  public void setRestrictExtendOfSpatialFilter(boolean restrictExtendOfSpatialFilter) {
    this.restrictExtendOfSpatialFilter = restrictExtendOfSpatialFilter;
  }

  public ExportSpaceToFiles withRestrictExtendOfSpatialFilter(boolean restrictExtendOfSpatialFilter) {
    setRestrictExtendOfSpatialFilter(restrictExtendOfSpatialFilter);
    return this;
  }

  public ExportSpaceToFiles withStepExecutionHeartBeatTimeoutOverride(int timeOutSeconds) {
    setStepExecutionHeartBeatTimeoutOverride(timeOutSeconds);
    return this;
  }

  {
    addOutputSets(List.of(
        new OutputSet(STATISTICS, SYSTEM, true),
        new OutputSet(EXPORTED_DATA, USER, false)
    ));
  }

  public SpatialFilter getSpatialFilter() {
    return spatialFilter;
  }

  public void setSpatialFilter(SpatialFilter spatialFilter) {
    this.spatialFilter = spatialFilter;
  }

  public ExportSpaceToFiles withSpatialFilter(SpatialFilter spatialFilter) {
    setSpatialFilter(spatialFilter);
    return this;
  }

  public PropertiesQuery getPropertyFilter() {
    return propertyFilter;
  }

  public void setPropertyFilter(PropertiesQuery propertyFilter) {
    this.propertyFilter = propertyFilter;
  }

  public ExportSpaceToFiles withPropertyFilter(PropertiesQuery propertyFilter){
    setPropertyFilter(propertyFilter);
    return this;
  }

  @Override
  protected boolean queryRunsOnWriter() throws WebClientException, SQLException, TooManyResourcesClaimed {
    return false;
  }

  public PatchOutputType getOutputType() {
    return outputType;
  }

  public void setOutputType(PatchOutputType outputType) {
    this.outputType = outputType;
  }

  public ExportSpaceToFiles withOutputType(PatchOutputType outputType) {
    setOutputType(outputType);
    return this;
  }

  /**
   * Determines whether this {@code ExportSpaceToFiles} step execution is equivalent to another step execution.
   *
   * <p>Equivalence is defined based on the following conditions:
   * <ul>
   *   <li>The other step execution must also be an instance of {@code ExportSpaceToFiles}.</li>
   *   <li>The space associated with this step must be in read-only mode.</li>
   *   <li>The maximum version of the space's statistics must match the current maximum version.</li>
   *   <li>The following properties must be equal between the two instances:
   *     <ul>
   *       <li>Space ID</li>
   *       <li>Context</li>
   *       <li>Version reference (if not null)</li>
   *       <li>Spatial filter (if not null)</li>
   *       <li>Property filter (if not null)</li>
   *       <li>System output usage flag</li>
   *     </ul>
   *   </li>
   * </ul>
   *
   * @param other The other {@link StepExecution} to compare against.
   * @return {@code true} if the other step execution is equivalent to this one; {@code false} otherwise.
   * @throws RuntimeException If an exception occurs while comparing values.
   */
  @Override
  public boolean isEquivalentTo(StepExecution other) {
    if (!(other instanceof ExportSpaceToFiles otherExport))
      return super.isEquivalentTo(other);

    try {
      return Objects.equals(otherExport.getSpaceId(), getSpaceId())
          && Objects.equals(otherExport.versionRef, versionRef)
                                                    //TODO: Check if that part is still necessary
          && (otherExport.context == context || (space().getExtension() == null && otherExport.context == null && context == SUPER))
          && Objects.equals(otherExport.spatialFilter, spatialFilter)
          && Objects.equals(otherExport.propertyFilter, propertyFilter)
          && Objects.equals(otherExport.spaceCreatedAt, spaceCreatedAt);
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  public List<Load> getNeededResources() {
    try {
      if (spatialFilter != null)
        return List.of(
            new Load().withResource(dbReader()).withEstimatedVirtualUnits(ESTIMATED_SPATIAL_FILTERED_PEAK_ACUS),
            new Load().withResource(IOResource.getInstance()).withEstimatedVirtualUnits(ESTIMATED_SPATIAL_FILTERED_IO_BYTES)
        );

      long estimatedIOBytes = getEstimatedIOBytes();
      double overallNeededAcus = calculateOverallNeededACUs();

      infoLog(JOB_EXECUTOR,  "Calculated ACUS: byteSize of layer: " + estimatedIOBytes
          + " => neededACUs:" + overallNeededAcus);

      return List.of(
          new Load().withResource(dbReader()).withEstimatedVirtualUnits(overallNeededAcus),
          new Load().withResource(IOResource.getInstance()).withEstimatedVirtualUnits(getEstimatedIOBytes()));
    }
    catch (WebClientException e) {
      throw new StepException("Error calculating the necessary resources for the step.", e).withRetryable(true);
    }
  }

  @Override
  protected double calculateOverallNeededACUs() {
    //maximum auf Acus - to prevent that job never gets executed. @TODO: check how to deal is maxUnits of DB
    final double maxAcus = 70;
    //exports are not as heavy as imports
    //TODO: Implement more specific load calculation that matches the actual use case of exporting data
    final double exportDivisor = 3;

    //Calculate the needed ACUs
    double neededAcus = ResourceAndTimeCalculator.getInstance().calculateNeededAcusFromByteSize(getEstimatedIOBytes())
            / exportDivisor;
    return Math.min(neededAcus, maxAcus);
  }

  protected long getEstimatedIOBytes() {
    StatisticsResponse statistics;
    try {
      statistics = spaceStatistics(context, true);
    } catch (WebClientException e) {
      throw new StepException("Error calculating the necessary resources for the step.", e).withRetryable(true);
    }
    return statistics.getDataSize().getValue();
  }

  @Override
  public int getTimeoutSeconds() {
    return 24 * 3600;
  }

  @Override
  public int getEstimatedExecutionSeconds() {
    //TODO: Fix estimation. Calculate estimatedSeconds on expected the number of features and the size of the data.
    if (estimatedSeconds == -1 && getSpaceId() != null) {
      estimatedSeconds = calculateExportTimeInSeconds(getSpaceId(), getUncompressedUploadBytesEstimation());
      infoLog(JOB_EXECUTOR, "Calculated estimatedSeconds: "+estimatedSeconds );
    }
    return estimatedSeconds;
  }

  @Override
  public void execute(boolean resume) throws Exception {
    //TODO: review if we still want the automatic thread calculation.
    //if(!(this instanceof ExportChangedTiles)) {
      //Set threadCount based on feature count
      StatisticsResponse statistics = loadSpaceStatistics(getSpaceId(), context, true);
      threadCount = statistics.getCount().getValue() > PARALLELIZATION_MIN_THRESHOLD ? PARALLELIZATION_THREAD_COUNT : 1;
    //}
    super.execute(resume);
  }

  private int calculateExportTimeInSeconds(String spaceId, long byteSize){
    int warmUpTime = 10;
    int bytesPerSecond = 57 * 1024 * 1024;
    return (int) (warmUpTime + ((double) byteSize / bytesPerSecond));
  }

  @Override
  public String getDescription() {
    return "Export data from space " + getSpaceId();
  }

  /**
   * Reads the space at the resolved version ref (READ_SNAPSHOT for a numeric ref, READ_HEAD otherwise). A composite space also claims
   * its base: with context DEFAULT a READ_SNAPSHOT at the bound base version, or READ_HEAD if the base is not bound; with context
   * EXTENSION READ_HEAD, also for a bound base. With context SUPER, only the base is read (READ_HEAD). Nested composites get no claims.
   * Subclasses (e.g., {@link ExportChangedTiles}) stay undeclared unless they override this method themselves.
   */
  @Override
  public List<Claim> declareClaims() {
    try {
      if (isNestedComposite())
        return null;

      if (context == SUPER) {
        //A SUPER export of a space without extension fails at execution anyway
        Space base = superSpace();
        return base == null ? null : List.of(Claim.readHead(base.getId()));
      }

      List<Claim> claims = new ArrayList<>();
      claims.add(readClaim(space(), versionRef));
      if (space().getExtension() != null) {
        Space base = superSpace();
        if (context != EXTENSION && boundBaseVersion != null)
          claims.add(Claim.readSnapshot(base.getId(), boundBaseVersion, base.getVersionsToKeep()));
        else
          claims.add(Claim.readHead(base.getId()));
      }
      return claims;
    }
    catch (WebClientException e) {
      throw new IllegalStateException("Unable to declare the claims of the export of " + getSpaceId(), e);
    }
  }

  @Override
  public boolean validate() throws ValidationException {
    super.validate();

    if (versionRef.isAllVersions())
      throw new ValidationException("It is not supported to export all versions at once.");

    try {
      if (!space().isActive())
        throw new ValidationException("The resource was deactivated. Could not export data from it.");

      /*
      The ref reaching this step says nothing about which space it was resolved against, or whether it was resolved at all - that can
      happen in TaskedSpaceBasedStep#prepare, in a compiler (see SpaceCopy) or in the caller. So a SUPER export of a bound composite
      can not be interpreted soundly; the base space can be exported directly by its own ID instead.
      TODO: Check whether this should be extended to composites without a bound base version - the same ambiguity applies there, it
       just has no bound version to contradict.
       */
      if (context == SUPER && boundBaseVersion() != null)
        throw new ValidationException("Exporting with context=" + SUPER + " is not supported for a resource which extends a specific base version."
                + " Export the base directly instead.");
    }
    catch (WebClientException e) {
      throw new ValidationException("Error loading the space: " + getSpaceId(), e);
    }

    //Validate input Geometry
    if (this.spatialFilter != null) {
      if(spatialFilter.getGeometry() == null)
        throw new ValidationException("Invalid arguments! Geometry cant be null!");

      //Before the JTS conversion, so that the position count rejects an oversized filter first
      GeometryValidator.validateSpatialFilter(spatialFilter);
      Geometry jtsGeometry = spatialFilter.getGeometry().getJTSGeometry();

      //Enhanced Check validation check of Geometry with JTS
      if(jtsGeometry != null && !jtsGeometry.isValid())
        throw new ValidationException("Invalid geometry in spatialFilter!");

      if(restrictExtendOfSpatialFilter) {
        try {
          Geometry bufferedGeo = GeoTools.applyBufferInMetersToGeometry(jtsGeometry, spatialFilter.getRadius());
          double areaInSquareKilometersFromGeometry = GeoTools.getAreaInSquareKilometersFromGeometry(bufferedGeo);
          if ( areaInSquareKilometersFromGeometry > MAX_ALLOWED_SPATIAL_FILTER_AREA_IN_SQUARE_KM) {
            throw new ValidationException( String.format("Invalid SpatialFilter! Provided area of filter geometry is to large! [%.2f km² > %d km²]",areaInSquareKilometersFromGeometry,
                MAX_ALLOWED_SPATIAL_FILTER_AREA_IN_SQUARE_KM));
          }
        } catch (FactoryException | org.geotools.api.referencing.operation.TransformException | TransformException |
                 NullPointerException e) {
          errorLog(JOB_VALIDATE,  e, "Invalid SpatialFilter provided! ", spatialFilter.getGeometry().serialize());
          throw new ValidationException("Invalid SpatialFilter!");
        }
      }
    }

      //TODO: Check if property validation is needed - in sense of searchableProperties
//      if(statistics.getCount().getValue() > 1_000_000 && getPropertyFilter() != null){
//        getPropertyFilter().getQueryKeys()
//          throw new ValidationException("is not a searchable property");
//      }

    return true;
  }

  @Override
  protected boolean onAsyncFailure() {
    //TODO
    return super.onAsyncFailure();
  }

  /**
   * Creates generic task items in the task and statistic table for each thread.
   * {@code generateTaskDataObject} is used to generate the task data for each thread.
   * This method can get overridden easily from other ExportProcesses.
   *
   * @return The number of task items created, which is equal to the calculated thread count.
   * @throws WebClientException If an error occurs while interacting with the web client.
   * @throws SQLException If an error occurs while executing SQL queries.
   * @throws TooManyResourcesClaimed If too many resources are claimed during the process.
   * @throws QueryBuildingException If an error occurs while building the SQL query.
   */
  protected List<ExportInput> createTaskItems()
          throws WebClientException, SQLException, TooManyResourcesClaimed, QueryBuildingException{
    int taskListCount = threadCount;

    //Todo: find a possibility to add more tasks if filters are set
    if(spatialFilter == null && propertyFilter == null) {
      //The dataSize includes indexes and other overhead so the resulting files will be smaller than the
      //defined MAX_BYTES_PER_TASK.
      Long estByteCount = spaceStatistics(context, true).getDataSize().getValue();
      infoLog(STEP_EXECUTE, "Retrieved estByteCount: " + estByteCount);
      long calculatedTaskCount = (estByteCount + MAX_BYTES_PER_TASK - 1) / MAX_BYTES_PER_TASK;
      // Ensure taskListCount does not exceed the maximum allowed limit
      taskListCount = (int) Math.min(calculatedTaskCount, MAX_TASK_COUNT);
    }

    //Resolve the i-range once and pre-calculate the i-range boundaries per task, persisting startI / endI into each task
    //input. This keeps the thread partitioning stable across resumes, even if writes happened in between, instead of
    //recomputing it against a changed table state (see generateContentQueryForExportPlugin).
    IRange iRange = resolveIRange();
    long iRangeSize = (long) Math.ceil((double) (iRange.maxI() - iRange.minI() + 1) / (double) taskListCount);

    return createExportInputs(taskListCount, iRange, iRangeSize);
  }

  private List<ExportInput> createExportInputs(int taskListCount, IRange iRange, long iRangeSize) {
    List<ExportInput> taskDataList = new ArrayList<>();

    for (int i = 0; i < taskListCount; i++) {
      long startI = iRange.minI() + i * iRangeSize;
      long endI = startI + iRangeSize - 1;
      if (outputType == CONSISTENT) {
        taskDataList.add(new ExportInput(i, startI, endI, INSERT));
        taskDataList.add(new ExportInput(i, startI, endI, UPDATE));
        taskDataList.add(new ExportInput(i, startI, endI, DELETE));
      }
      else
        taskDataList.add(new ExportInput(i, startI, endI));
    }
    return taskDataList;
  }

  /**
   * Builds the SQL query for a specific export task to S3 using the AWS RDS export plugin.
   *
   * @param taskId The unique identifier for the export task.
   * @param taskInput The input data for the export task.
   * @param failureCallback The callback to be used in case of failure.
   * @return The constructed SQLQuery for the export operation.
   * @throws QueryBuildingException If an error occurs while building the SQL query.
   * @throws TooManyResourcesClaimed If too many resources are claimed during the process.
   * @throws WebClientException If an error occurs while interacting with the web client.
   * @throws InvalidGeometryException If the geometry provided is invalid.
   */
  @Override
  protected SQLQuery buildTaskQuery(Integer taskId, ExportInput taskInput, String failureCallback)
          throws QueryBuildingException, TooManyResourcesClaimed, WebClientException, InvalidGeometryException {
    return buildExportToS3PluginQuery(
            buildDownloadUrlForTaskInput(taskInput),
            taskId,
            generateContentQueryForExportPlugin(taskInput), failureCallback);
  }

  private DownloadUrl buildDownloadUrlForTaskInput(ExportInput taskInput) {
    if (outputType == LEGACY)
      return new DownloadUrl().withS3Key(
          toS3Path(getOutputSet(EXPORTED_DATA)) + "/" + taskInput.threadId() + "/" + UUID.randomUUID() + ".json");
    else if (outputType == CONSISTENT)
      return new DownloadUrl().withS3Key(
          toS3Path(getOutputSet(EXPORTED_DATA)) + "/" + toFolderName(taskInput.operation()) + "/" + taskInput.threadId() + "/"
              + UUID.randomUUID() + ".json");
    else
      throw new StepException("Invalid outputType: " + outputType);
  }

  private static String toFolderName(Operation operation) {
    return switch (operation) {
      case INSERT -> "inserted";
      case UPDATE -> "updated";
      case DELETE -> "deleted";
    };
  }

  @Override
  protected void processFinalizedTasks(List<FinalizedTaskItem<ExportInput, ExportOutput>> finalizedTaskItems) throws IOException{
    TransportStatistics transportStatistics = new TransportStatistics(0, 0, 0);

    if(!finalizedTaskItems.isEmpty()){
      long totalRows = finalizedTaskItems.stream().mapToLong(item -> item.output().rows()).sum();
      long totalBytes = finalizedTaskItems.stream().mapToLong(item -> item.output().bytes()).sum();
      int totalFiles = (int) finalizedTaskItems.stream().mapToLong(item -> item.output().files()).sum();
      transportStatistics = new TransportStatistics(totalRows, totalBytes, totalFiles);
    }

    infoLog(STEP_ON_ASYNC_SUCCESS,  "Job Statistics: bytes=" + transportStatistics.byteSize
            + " files=" + transportStatistics.fileCount);

    registerOutputs(List.of(
            new FeatureStatistics()
                    .withFeatureCount(transportStatistics.rowCount)
                    .withByteSize(transportStatistics.byteSize)
                    .withVersionRef(providedVersionRef)
                    .withFileName(STATISTICS + ".json")
    ), STATISTICS);
  }

  protected GetFeaturesByGeometryInput createGetFeaturesByGeometryInput(Space space, SpaceContext targetContext, SpatialFilter spatialFilter, Ref versionRef)
      throws WebClientException, TooManyResourcesClaimed {

    return new GetFeaturesByGeometryInput(space.getId(), hubWebClient().loadConnector(space.getStorage().getId()).params,
        resolveReadableSpaceParamsOrFail(space, space()), targetContext, space.getVersionsToKeep(), minSpaceVersion,
        versionRef, spatialFilter != null ? spatialFilter.getGeometry() : null, spatialFilter != null ? spatialFilter.getRadius() : 0,
        spatialFilter != null && spatialFilter.isClip(), propertyFilter);
  }

  private SQLQuery buildExportToS3PluginQuery(DownloadUrl downloadUrl, int taskId, String contentQuery, String failureCallback) {
    return getQueryBuilder().buildExportToS3PluginQuery(
            taskId,
            downloadUrl,
            bucketRegion(),
            new LambdaStepRequest().withStep(this).serialize(),
            getwOwnLambdaArn().toString(),
            getwOwnLambdaArn().getRegion(),
            contentQuery,
            failureCallback);
  }

  private IRange resolveIRange() {
    try {
      String table = getReadableRootTableNameOrFail(context == SUPER ? superSpace() : space(), space());
      IRange iRange = loadIRange(table);
      if (space().getExtension() != null && (context == DEFAULT || context == null
              //TODO: Hack because of internal usage of Context.X
              || context == EXTENSION)) {
        Space superSpace = superSpace();
        iRange = iRange.union(loadIRange(getReadableRootTableNameOrFail(superSpace, space())));
        //For a 2-level composite the export query also reads the root table, so its i values have to be covered too
        if (superSpace.getExtension() != null)
          iRange = iRange.union(loadIRange(getReadableRootTableNameOrFail(space(superSpace.getExtension().getSpaceId()), space())));
      }
      //just to display calculated ranges in admin view.
      this.minI = iRange.minI;
      this.maxI = iRange.maxI;
      return iRange;
    }
    catch (Exception e) {
      throw new StepException(e.getMessage(), e);
    }
  }

  private IRange loadIRange(String table) throws WebClientException, SQLException, TooManyResourcesClaimed {
    Database dbReader = dbReader();
    return runReadQuerySync(getQueryBuilder().buildIRangeQuery(table), dbReader, 0d, rs -> {
      if (!rs.next())
        throw new StepException("Error while loading min / max i values.");
      return new IRange(rs.getLong("min_i"), rs.getLong("max_i"));
    });
  }

  private record IRange(long minI, long maxI) {
    IRange union(IRange other) {
      return new IRange(Math.min(minI, other.minI), Math.max(maxI, other.maxI));
    }
  }

  /**
   * Generates a content query for the export plugin based on the task data and context. This method
   * can get overridden easily from other ExportProcesses.
   *
   * We will build here a GetFeaturesByGeometry query and add a custom thread condition to it
   *
   * @param taskInput The task data containing generic task data.
   * @return The generated content query as a string.
   * @throws WebClientException If an error occurs while interacting with the web client.
   * @throws TooManyResourcesClaimed If too many resources are claimed during the process.
   * @throws QueryBuildingException If an error occurs while building the SQL query.
   */
  protected String generateContentQueryForExportPlugin(ExportInput taskInput) throws WebClientException, TooManyResourcesClaimed,
      QueryBuildingException, InvalidGeometryException {
    Space space = context == SUPER ? superSpace() : space();
    SpaceContext targetContext = context == null ? DEFAULT : context == EXTENSION ? X : context;

    return outputType == CONSISTENT
        ? getFolderPatchQuery(space, targetContext, taskInput) : getFlatPatchQuery(space, targetContext, taskInput);
  }

  /**
   * The version this space binds its base space to, or null if it does not extend a specific version.
   */
  private Long boundBaseVersion() throws WebClientException {
    return space().getExtension() == null ? null : space().getExtension().getVersion();
  }

  private String getFlatPatchQuery(Space space, SpaceContext targetContext, ExportInput taskInput) throws TooManyResourcesClaimed, WebClientException, QueryBuildingException {
    GetFeaturesByGeometryBuilder queryBuilder = new GetFeaturesByGeometryBuilder()
        .withDataSourceProvider(requestResource(dbReader(), 0));

    GetFeaturesByGeometryInput input = createGetFeaturesByGeometryInput(space, targetContext, spatialFilter, versionRef);
    return queryBuilder
            //Thread Condition (based on I)
            .withAdditionalFilterFragment(getQueryBuilder().buildIRangeFragment(taskInput.startI(), taskInput.endI()))
            .buildQuery(input)
            .toExecutableQueryString();
  }

  private String getFolderPatchQuery(Space space, SpaceContext targetContext, ExportInput taskInput)
      throws TooManyResourcesClaimed, WebClientException, QueryBuildingException {
    IterateChangesetsBuilder queryBuilder = new IterateChangesetsBuilder()
        .withDataSourceProvider(requestResource(dbReader(), 0));

    IterateChangesetsInput input = createIterateChangesetsInput(space, targetContext, versionRef, taskInput.operation(), taskInput.startI(),
        taskInput.endI());

    return queryBuilder
        .buildQuery(input)
        .toExecutableQueryString();
  }

  private IterateChangesetsInput createIterateChangesetsInput(Space space, SpaceContext targetContext, Ref versionRef, Operation operation,
      long startI, long endI) throws WebClientException, TooManyResourcesClaimed {
    return new IterateChangesetsInput(
        space.getId(),
        hubWebClient().loadConnector(space.getStorage().getId()).params,
        resolveReadableSpaceParamsOrFail(space, space()),
        targetContext,
        space.getVersionsToKeep(),
        minSpaceVersion,
        versionRef,
        -1L, //startTime TBD
        -1L, //endTime TBD
        squashedData,
        operation,
        startI,
        endI);
  }

  private ExportQueryBuilder getQueryBuilder() {
    if (exportQueryBuilder == null)
      exportQueryBuilder = initQueryBuilder(ExportQueryBuilder::new);
    return exportQueryBuilder;
  }

  private record TransportStatistics(long rowCount, long byteSize, int fileCount) {}

  public enum PatchOutputType {
    CONSISTENT,

    /**
     * @deprecated Use {@link #CONSISTENT} instead. The LEGACY output type is deprecated and may be removed in future versions.
     */
    @Deprecated
    LEGACY
  }
}
