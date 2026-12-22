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

package com.here.xyz.jobs.steps.compiler;

import static com.here.xyz.jobs.steps.Step.InputSet.USER_INPUTS;
import static com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes.INDEX_PLAN;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.Format.ROWS_JSONB_V1;
import static com.here.xyz.util.db.pg.IndexHelper.SystemIndex.NEXT_VERSION;
import static com.here.xyz.util.db.pg.IndexHelper.SystemIndex.OPERATION;
import static com.here.xyz.util.db.pg.IndexHelper.SystemIndex.VERSION_ID;

import com.google.common.collect.Lists;
import com.here.xyz.events.ContextAwareEvent.SpaceContext;
import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.datasets.DatasetDescription.Space;
import com.here.xyz.jobs.datasets.Files;
import com.here.xyz.jobs.datasets.files.Csv;
import com.here.xyz.jobs.datasets.files.FileFormat;
import com.here.xyz.jobs.datasets.files.FileInputSettings;
import com.here.xyz.jobs.datasets.files.GeoJson;
import com.here.xyz.jobs.steps.CompilationStepGraph;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.JobCompiler.CompilationError;
import com.here.xyz.jobs.steps.Step.InputSet;
import com.here.xyz.jobs.steps.StepExecution;
import com.here.xyz.jobs.steps.compiler.tools.IndexCompilerHelper;
import com.here.xyz.jobs.steps.impl.AnalyzeSpaceTable;
import com.here.xyz.jobs.steps.impl.AttachHashedHead;
import com.here.xyz.jobs.steps.impl.CreateIndex;
import com.here.xyz.jobs.steps.impl.DropIndexes;
import com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace;
import com.here.xyz.jobs.steps.impl.transport.rows.ConvertGeoJsonToRows;
import com.here.xyz.jobs.steps.impl.transport.rows.RemoveRowFiles;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.util.db.pg.IndexHelper.Index;
import com.here.xyz.util.db.pg.IndexHelper.SystemIndex;
import com.here.xyz.util.web.HubWebClient;
import com.here.xyz.util.web.XyzWebClient.ErrorResponseException;
import com.here.xyz.util.web.XyzWebClient.WebClientException;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class ImportFromFiles implements JobCompilationInterceptor {
  private static final Logger logger = LogManager.getLogger();
  public static Set<Class<? extends Space>> allowedTargetTypes = new HashSet<>(Set.of(Space.class));

  @Override
  public boolean chooseMe(Job job) {
    return job.getProcess() == null && job.getSource() instanceof Files files && isSupportedFormat(files)
        && allowedTargetTypes.contains(job.getTarget().getClass());
  }

  private boolean isSupportedFormat(Files files) {
    return files.getInputSettings().getFormat() instanceof GeoJson;
  }

  @Override
  public CompilationStepGraph compile(Job job) {
    Space targetSpace = (Space) job.getTarget();
    FileInputSettings fileInputSettings = ((Files) job.getSource()).getInputSettings();
    return compile(targetSpace, USER_INPUTS.get(), fileInputSettings);
  }

  public static CompilationStepGraph compile(Space<?> targetSpace, InputSet dataInputSet, FileInputSettings fileInputSettings) {
    return compile(targetSpace, dataInputSet, fileInputSettings, HubWebClient.getInstance(Config.instance.HUB_ENDPOINT));
  }

  public static CompilationStepGraph compile(Space<?> targetSpace, InputSet dataInputSet, FileInputSettings fileInputSettings, HubWebClient hubWebClient) {
    String spaceId = targetSpace.getId();
    final FileFormat sourceFormat = fileInputSettings.getFormat();

    if (!(sourceFormat instanceof GeoJson))
      throw new CompilationError("Unsupported import file format: " + sourceFormat.getClass().getSimpleName());

    //This validation check is necessary to deliver a constructive error to the user - otherwise keepIndices will throw a runtime error.
    checkIfSpaceIsAccessible(spaceId, hubWebClient);

    //Recognize a user-provided space context (e.g. context=EXTENSION) on the target and forward it to the selected writer
    SpaceContext targetContext = targetSpace.getFilters() != null ? targetSpace.getFilters().getContext() : null;

    TaskedImportFilesToSpace importFilesStep = new TaskedImportFilesToSpace() //Perform import
        .withEntityPerLine(getEntityPerLine(sourceFormat))
        .withSpaceId(spaceId)
        .withContext(targetContext)
        .withVersionRef(new Ref(Ref.HEAD))
        .withInputSets(List.of(dataInputSet));

    try {
      if (importFilesStep.useFeatureWriter())
        //Perform only the import Step
        return (CompilationStepGraph) new CompilationStepGraph().addExecution(importFilesStep);
    }
    catch (WebClientException e) {
      throw new CompilationError("Error retrieving statistics for target resource during compilation!", e);
    }

    //perform full Import with all 11 Steps (IDX deletion/creation..)
    return compileTaskedImportSteps(importFilesStep);
  }

  public static CompilationStepGraph compileWrapWithDropRecreateIndices(String spaceId, StepExecution stepExecution) {
    return compileWrapWithDropRecreateIndices(spaceId, stepExecution, null);
  }

  public static CompilationStepGraph compileWrapWithDropRecreateIndices(String spaceId, StepExecution stepExecution, List<Index> keepIndices) {
    //NOTE: drop/create indices is also used by SpaceCopy compiler
    CompilationStepGraph wrappedStepGraph = (CompilationStepGraph) new CompilationStepGraph()
        //Drop existing indices. A lazy space gets its table here, without the indices that are created afterwards.
        .addExecution(dropIndexes(spaceId, keepIndices))
        .addExecution(stepExecution);
    return addRootIndexAndAnalyzeSteps(wrappedStepGraph, spaceId);
  }

  private static DropIndexes dropIndexes(String spaceId, List<Index> keepIndices) {
    return new DropIndexes().withSpaceId(spaceId).withSpaceDeactivation(true).withIndexWhiteList(keepIndices)
        .withMaterializeLazyTable(true);
  }

  /**
   * Adds the creation of the indexes of the space table, the on-demand indexes and the analysis, which also reactivates the space.
   */
  private static CompilationStepGraph addRootIndexAndAnalyzeSteps(CompilationStepGraph wrappedStepGraph, String spaceId) {
    //NOTE: VIZ index will be created separately in a sequential step afterwards (see below)
    List<SystemIndex> indices = Stream.of(SystemIndex.values()).filter(index -> index != SystemIndex.VIZ).toList();
    //Split the work in three parallel tasks for now
    List<List<SystemIndex>> indexTasks = Lists.partition(indices, indices.size() / 3);
    wrappedStepGraph
        //NOTE: Create *all* indices in parallel, make sure to (at least) keep the viz-index sequential #postgres-issue-with-partitions
        //No need to filter out indices from "keepIndices" as create index query checks for "IF NOT EXISTS"
        .addExecution(new CompilationStepGraph() //Create all the base indices semi-parallel
            .addExecution(new CompilationStepGraph().withExecutions(toSequentialSteps(spaceId, indexTasks.get(0))))
            .addExecution(new CompilationStepGraph().withExecutions(toSequentialSteps(spaceId, indexTasks.get(1))))
            .addExecution(new CompilationStepGraph().withExecutions(toSequentialSteps(spaceId, indexTasks.get(2))))
            .withParallel(true))
        .addExecution(new CreateIndex().withIndex(SystemIndex.VIZ).withSpaceId(spaceId));

    CompilationStepGraph onDemandIndexSteps = IndexCompilerHelper.compileOnDemandIndexSteps(spaceId);
    if (!onDemandIndexSteps.isEmpty())
      wrappedStepGraph.addExecution(onDemandIndexSteps);

    wrappedStepGraph.addExecution(new AnalyzeSpaceTable().withSpaceId(spaceId));

    return wrappedStepGraph;

  }

  /**
   * @return Whether the job service setting {@code EMPTY_LAYER_IMPORT_FLOW} selects the row flow for imports into empty layers:
   *  true only for {@code ROWS}, in any case. Without a job service config, for an unset value and for {@code TRIGGER} it is false;
   *  any other value is logged as an error and gives false, so that a typo keeps the trigger path.
   */
  public static boolean rowFlowSelected() {
    com.here.xyz.jobs.service.Config config = com.here.xyz.jobs.service.Config.instance;
    String flow = config == null ? null : config.EMPTY_LAYER_IMPORT_FLOW;
    if (flow == null || flow.isBlank() || flow.equalsIgnoreCase("TRIGGER"))
      return false;
    if (flow.equalsIgnoreCase("ROWS"))
      return true;
    logger.error("Unknown value \"{}\" of the setting EMPTY_LAYER_IMPORT_FLOW, imports into empty layers use TRIGGER.", flow);
    return false;
  }

  public static CompilationStepGraph compileTaskedImportSteps(TaskedImportFilesToSpace importFilesStep) {
    if (importFilesStep.getFormat() == ROWS_JSONB_V1)
      throw new CompilationError("An import step with prepared row files (" + ROWS_JSONB_V1 + ") can not be compiled into an import "
          + "graph, only GeoJSON inputs are converted into rows by the compiler.");
    try {
      Optional<CompilationStepGraph> rowFlow = compileRowFlowIfSelected(importFilesStep);
      if (rowFlow.isPresent())
        return rowFlow.get();
      //Keep these indices when staged feature writes are used
      List<Index> whiteListIndex = importFilesStep.useFeatureWriter() ? List.of(VERSION_ID, NEXT_VERSION, OPERATION) : null;
      return compileWrapWithDropRecreateIndices(importFilesStep.getSpaceId(), importFilesStep, whiteListIndex);
    } catch (WebClientException e) {
      throw new CompilationError("Unexpected error occurred during compilation", e);
    }
  }

  /**
   * @return The step graph of the row flow for the import step, if the setting EMPTY_LAYER_IMPORT_FLOW selects it
   *     ({@link #rowFlowSelected()}, checked first, so that the trigger path adds no call to the Hub) and the target qualifies
   *     ({@link TaskedImportFilesToSpace#qualifiesForRowFlow()}); empty otherwise
   */
  public static Optional<CompilationStepGraph> compileRowFlowIfSelected(TaskedImportFilesToSpace importFilesStep)
      throws WebClientException {
    if (!rowFlowSelected() || !importFilesStep.qualifiesForRowFlow())
      return Optional.empty();
    return Optional.of(compileRowFlowImportSteps(importFilesStep));
  }

  /**
   * The row flow of an import into an empty layer: the GeoJSON inputs are converted into row files, which the import loads into a
   * detached hash-partitioned head; then the row files are removed, the indexes of the leaves are built and the head is attached,
   * followed by the same index and analyze steps as the trigger path.
   */
  private static CompilationStepGraph compileRowFlowImportSteps(TaskedImportFilesToSpace importStep) {
    String spaceId = importStep.getSpaceId();
    //Before the input sets change, so that the import keeps the estimates of its inputs
    importStep.freezeInputEstimates();
    ConvertGeoJsonToRows convert = new ConvertGeoJsonToRows()
        .withInputSets(importStep.getInputSets())
        .withRetainMetadata(importStep.isRetainMetadata())
        .withEntityPerLine(importStep.getEntityPerLine())
        .withUncompressedUploadBytesEstimation(importStep.getUncompressedUploadBytesEstimation())
        .withNotReusable(true);
    importStep
        .withFormat(ROWS_JSONB_V1)
        .withInputSets(List.of(new InputSet(convert.getOutputSet(ConvertGeoJsonToRows.ROWS))))
        .withNotReusable(true);
    BuildHashedHeadIndexes build = new BuildHashedHeadIndexes()
        .withSpaceId(spaceId)
        .withOnDemandIndexes(IndexCompilerHelper.getActiveSearchableProperties(spaceId))
        .withUncompressedUploadBytesEstimation(importStep.getUncompressedUploadBytesEstimation());
    CompilationStepGraph graph = (CompilationStepGraph) new CompilationStepGraph()
        .addExecution(dropIndexes(spaceId, null))
        .addExecution(convert)
        .addExecution(importStep)
        .addExecution(new RemoveRowFiles().withConversionStepId(convert.getId()))
        .addExecution(build)
        .addExecution(new AttachHashedHead().withSpaceId(spaceId).withInputSets(List.of(new InputSet(build.getOutputSet(INDEX_PLAN)))));
    return addRootIndexAndAnalyzeSteps(graph, spaceId);
  }

  private static TaskedImportFilesToSpace.EntityPerLine getEntityPerLine(FileFormat format) {
    return TaskedImportFilesToSpace.EntityPerLine.valueOf((format instanceof GeoJson geoJson
            ? geoJson.getEntityPerLine()
            : ((Csv) format).getEntityPerLine()).toString());
  }

  private static List<StepExecution> toSequentialSteps(String spaceId, List<SystemIndex> indices) {
    return indices.stream().map(index -> new CreateIndex().withIndex(index).withSpaceId(spaceId)).collect(Collectors.toList());
  }

  private static void checkIfSpaceIsAccessible(String spaceId, HubWebClient hubWebClient) throws CompilationError {
    try {
      hubWebClient.loadSpaceStatistics(spaceId);
    }
    catch (WebClientException e) {
      if (e instanceof ErrorResponseException err && err.getStatusCode() == 428)
        throw new CompilationError("Target Layer is deactivated!");
      throw new CompilationError("Target is not accessible!" + e.getMessage());
    }
  }
}
