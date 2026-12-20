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

package com.here.xyz.jobs.util.test;

import static com.google.common.net.HttpHeaders.CONTENT_TYPE;
import static com.here.xyz.jobs.steps.Step.InputSet.DEFAULT_SET_NAME;
import static com.here.xyz.jobs.steps.execution.LambdaBasedStep.LambdaStepRequest.RequestType.START_EXECUTION;
import static com.here.xyz.jobs.steps.execution.LambdaBasedStep.LambdaStepRequest.RequestType.SUCCESS_CALLBACK;
import static com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace.Format;
import static com.here.xyz.jobs.steps.inputs.Input.inputS3Prefix;
import static com.here.xyz.util.Random.randomAlpha;
import static com.here.xyz.util.db.pg.IndexHelper.buildSpaceTableDropIndexQueries;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.getTableNameFromSpaceParamsOrSpaceId;
import static java.net.http.HttpClient.Redirect.NORMAL;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.util.IOUtils;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.google.common.io.ByteStreams;
import com.google.common.net.MediaType;
import com.here.xyz.XyzSerializable;
import com.here.xyz.events.ContextAwareEvent;
import com.here.xyz.events.ContextAwareEvent.SpaceContext;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.jobs.steps.execution.LambdaBasedStep;
import com.here.xyz.jobs.steps.impl.DropIndexes;
import com.here.xyz.jobs.steps.impl.transport.BuildHashedHeadIndexes;
import com.here.xyz.jobs.steps.impl.transport.CountSpace;
import com.here.xyz.jobs.steps.impl.transport.ExportSpaceToFiles;
import com.here.xyz.jobs.steps.impl.transport.TaskedImportFilesToSpace;
import com.here.xyz.jobs.steps.impl.transport.tools.ImportQueryBuilder;
import com.here.xyz.jobs.steps.outputs.DownloadUrl;
import com.here.xyz.jobs.steps.outputs.Output;
import com.here.xyz.jobs.util.S3Client;
import com.here.xyz.models.geojson.coordinates.PointCoordinates;
import com.here.xyz.models.geojson.implementation.Feature;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.models.geojson.implementation.Point;
import com.here.xyz.models.geojson.implementation.Properties;
import com.here.xyz.models.hub.Connector;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.models.hub.Space;
import com.here.xyz.models.hub.Tag;
import com.here.xyz.responses.StatisticsResponse;
import com.here.xyz.util.db.ConnectorParameters;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import com.here.xyz.util.db.datasource.DatabaseSettings;
import com.here.xyz.util.db.datasource.DatabaseSettings.ScriptResourcePath;
import com.here.xyz.util.db.datasource.PooledDataSources;
import com.here.xyz.util.db.pg.IndexHelper.Index;
import com.here.xyz.util.db.pg.IndexHelper.OnDemandIndex;
import com.here.xyz.util.db.pg.IndexHelper.SystemIndex;
import com.here.xyz.util.service.BaseConfig;
import com.here.xyz.util.service.BaseHttpServerVerticle.ValidationException;
import com.here.xyz.util.service.aws.lambda.SimulatedContext;
import com.here.xyz.util.web.HubWebClient;
import com.here.xyz.util.web.XyzWebClient;
import com.here.xyz.util.web.XyzWebClient.WebClientException;
import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.lambda.LambdaClient;
import software.amazon.awssdk.services.lambda.model.InvokeRequest;

public class StepTestBase {

  public static final Config config = new Config();
  protected static final String LAMBDA_ARN = "arn:aws:lambda:us-east-1:000000000000:function:job-step";
  private static final long INITIAL_TASK_WAIT_MILLIS = 1_000;
  private static final long TASK_POLL_INTERVAL_MILLIS = 100;
  /** A task item is finalized through a lambda callback from the database. A lost one would wait forever. */
  private static final long TASK_WAIT_TIMEOUT_MILLIS = 5 * 60 * 1_000;
  private static final long INITIAL_QUERY_WAIT_MILLIS = 500;
  private static final long QUERY_POLL_INTERVAL_MILLIS = 100;
  private static final long QUERY_WAIT_TIMEOUT_MILLIS = 5 * 60 * 1_000;
  private static final long MATERIALIZATION_POLL_INTERVAL_MILLIS = 100;
  private static final long MATERIALIZATION_WAIT_TIMEOUT_MILLIS = 10_000;
  private static final Logger logger = LogManager.getLogger();
  private static final S3Client s3Client;
  private static final String PG_HOST = System.getProperty("pg.host", "localhost");
  private static final String PG_DB = "postgres";
  private static final String PG_USER = "postgres";
  private static final String PG_PW = "password";
  private static final String SCHEMA = "public";
  private static final long TASK_FINALIZATION_TIMEOUT_NANOS = TimeUnit.MINUTES.toNanos(2);
  private static LambdaClient lambdaClient;
  private static PooledDataSources testDatasource;

  static {
    try {

      Config.instance.JOBS_S3_BUCKET = "test-bucket";
      Config.instance.AWS_REGION = "us-east-1";
      Config.instance.ECPS_PHRASE = "local";
      Config.instance.HUB_ENDPOINT = "http://" + System.getProperty("hub.host", "localhost") + ":8080/hub";
      Config.instance.JOB_API_ENDPOINT = new URL("http://" + System.getProperty("job.host", "localhost") + ":7070");
      Config.instance.LOCALSTACK_ENDPOINT = new URI("http://" + System.getProperty("localstack.host", "localhost") + ":4566");
      BaseConfig.instance.HUB_WEB_CLIENT_CACHE_TTL = 0;
      s3Client = S3Client.getInstance();
      lambdaClient = LambdaClient.builder()
          .region(Region.of(Config.instance.AWS_REGION))
          .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("localstack", "localstack")))
          .endpointOverride(Config.instance.LOCALSTACK_ENDPOINT)
          .build();
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  protected String SPACE_ID = getClass().getSimpleName() + "_" + randomAlpha(5);
  protected String JOB_ID = generateJobId();

  private HubWebClient hubWebClient() {return HubWebClient.getInstance(config.HUB_ENDPOINT);}

  public String generateJobId() {
    return getClass().getSimpleName() + "_" + randomAlpha(5);
  }

  protected Space createSpace(String spaceId) {
    return createSpace(new Space().withId(spaceId), false);
  }

  protected Space createSpace(Space space, boolean force) {
    String title = "test space for jobs";
    try {
      space.setTitle(title);
      return hubWebClient().createSpace(space);
    }
    catch (XyzWebClient.ErrorResponseException e) {
      if (e.getErrorResponse().statusCode() == 409) {
        deleteSpace(space.getId());
        return createSpace(space, false);
      }
      else {
        System.out.println("Hub Error: " + e.getMessage());
      }
    }
    catch (XyzWebClient.WebClientException e) {
      System.out.println("Hub Error: " + e.getMessage());
    }
    return null;
  }

  /**
   * @return The current config of the space, read through the Hub without its cache
   */
  protected Space loadSpace(String spaceId) {
    try {
      return hubWebClient().loadSpace(spaceId, true);
    }
    catch (XyzWebClient.WebClientException e) {
      throw new AssertionError("Unable to load space " + spaceId, e);
    }
  }

  protected void patchSpace(String spaceId, Map<String, Object> spaceUpdates) {
    try {
      hubWebClient().patchSpace(spaceId, spaceUpdates);
    }
    catch (XyzWebClient.WebClientException e) {
      System.out.println("Hub Error: " + e.getMessage());
    }
  }


  protected void createTag(String spaceId, Tag tag) {
    try {
      hubWebClient().postTag(spaceId, tag);
    }
    catch (XyzWebClient.WebClientException e) {
      System.out.println("Hub Error: " + e.getMessage());
    }
  }

  protected void deleteTag(String spaceId, String tagId) {
    try {
      hubWebClient().deleteTag(spaceId, tagId);
    }
    catch (XyzWebClient.WebClientException e) {
      System.out.println("Hub Error: " + e.getMessage());
    }
  }

  protected void deleteSpace(String spaceId) {
    try {
      hubWebClient().deleteSpace(spaceId);
    }
    catch (XyzWebClient.WebClientException e) {
      System.out.println("Hub Error: " + e.getMessage());
    }
  }

  protected StatisticsResponse getStatistics(String spaceId) {
    return getStatistics(spaceId, true);
  }

  protected StatisticsResponse getStatistics(String spaceId, boolean fastMode) {
    try {
      return hubWebClient().loadSpaceStatistics(spaceId, SpaceContext.DEFAULT, true, fastMode);
    }
    catch (XyzWebClient.WebClientException e) {
      System.out.println("Hub Error: " + e.getMessage());
    }
    return null;
  }

  protected FeatureCollection getFeaturesFromSmallSpace(String spaceId, String propertyFilter, boolean force2D) {
    try {
      return hubWebClient().getFeaturesFromSmallSpace(spaceId, SpaceContext.DEFAULT, propertyFilter, force2D);
    }
    catch (XyzWebClient.WebClientException e) {
      System.out.println("Hub Error: " + e.getMessage());
    }
    return null;
  }

  protected FeatureCollection getFeaturesFromSmallSpace(String spaceId, ContextAwareEvent.SpaceContext context, String propertyFilter,
      boolean force2D) {
    try {
      return hubWebClient().getFeaturesFromSmallSpace(spaceId, context, propertyFilter, force2D);
    }
    catch (XyzWebClient.WebClientException e) {
      System.out.println("Hub Error: " + e.getMessage());
    }
    return null;
  }

  protected FeatureCollection customReadFeaturesQuery(String spaceId, String customPath) {
    try {
      return hubWebClient().customReadFeaturesQuery(spaceId, customPath);
    }
    catch (XyzWebClient.WebClientException e) {
      throw new AssertionError("Unable to read " + customPath + " from space " + spaceId, e);
    }
  }

  protected Feature simpleFeature(String id) {
    return new Feature().withId(id).withGeometry(new Point().withCoordinates(new PointCoordinates(10, 10)));
  }

  protected void putFeatureToSpace(String spaceId, Feature feature) {
    putFeatureCollectionToSpace(spaceId, new FeatureCollection().withFeatures(List.of(feature)));
  }

  protected void putFeatureCollectionToSpace(String spaceId, FeatureCollection fc) {
    try {
      hubWebClient().putFeaturesWithoutResponse(spaceId, fc);
    }
    catch (XyzWebClient.WebClientException e) {
      System.out.println("Hub Error: " + e.getMessage());
      return;
    }
    awaitLazyTableCleared(spaceId);
  }

  protected void deleteFeaturesInSpace(String spaceId, List<String> ids) {
    try {
      hubWebClient().deleteFeatures(spaceId, ids);
    }
    catch (XyzWebClient.WebClientException e) {
      System.out.println("Hub Error: " + e.getMessage());
      return;
    }
    awaitLazyTableCleared(spaceId);
  }

  protected void putRandomFeatureCollectionToSpace(String spaceId, int featureCount) {
    try {
      hubWebClient().putFeaturesWithoutResponse(spaceId, ContentCreator.generateRandomFeatureCollection(featureCount));
    }
    catch (XyzWebClient.WebClientException e) {
      System.out.println("Hub Error: " + e.getMessage());
      return;
    }
    awaitLazyTableCleared(spaceId);
  }

  protected void putRandomFeatureCollectionToSpace(String spaceId, int featureCount, float xmin, float ymin, float xmax, float ymax) {
    try {
      hubWebClient().putFeaturesWithoutResponse(spaceId,
          ContentCreator.generateRandomFeatureCollection(featureCount, xmin, ymin, xmax, ymax));
    }
    catch (XyzWebClient.WebClientException e) {
      System.out.println("Hub Error: " + e.getMessage());
      return;
    }
    awaitLazyTableCleared(spaceId);
  }

  /**
   * A write that materializes a lazy space's table clears its {@code lazyTable} flag only after the write's response
   * (see {@code LazyTableClearing}), so a statistics read right after such a write can still see that flag and read the
   * empty-space template instead of the table the write just went to. Waits for the clear with a cheap space-config
   * read instead of a connector round-trip, and returns immediately for a space that was not lazy to begin with.
   */
  private void awaitLazyTableCleared(String spaceId) {
    long deadline = System.currentTimeMillis() + MATERIALIZATION_WAIT_TIMEOUT_MILLIS;
    while (isLazyTable(spaceId)) {
      if (System.currentTimeMillis() > deadline)
        return;
      try {
        Thread.sleep(MATERIALIZATION_POLL_INTERVAL_MILLIS);
      }
      catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  private boolean isLazyTable(String spaceId) {
    try {
      Space space = hubWebClient().loadSpace(spaceId, true);
      return space.getStorage() != null && Space.isLazyTable(space.getStorage().getParams());
    }
    catch (XyzWebClient.WebClientException e) {
      return false;
    }
  }

  protected void deleteAllExistingIndices(String tableName) throws SQLException {
    List<String> existingIndexes = getAllExistingIndices(tableName).stream().map(i ->i.getIndexName(tableName)).toList();
    List<SQLQuery> dropQueries = buildSpaceTableDropIndexQueries(SCHEMA, existingIndexes);
    SQLQuery.join(dropQueries, ";").write(getDataSourceProvider());
  }

  protected List<Index> getAllExistingIndices(String tableName) throws SQLException {
    return new SQLQuery("SELECT * FROM xyz_index_list_all_available(#{schema}, #{table});")
            .withNamedParameter("schema", SCHEMA)
            .withNamedParameter("table", tableName)
            .run(getDataSourceProvider(), DropIndexes::getIndicesFromResultSet);
  }

  protected List<Index> getOnDemandIndices(String spaceId) throws SQLException {
    return getIndices(spaceId, false, true);
  }

  protected List<Index> getSystemIndices(String spaceId) throws SQLException {
    return getIndices(spaceId, true, false);
  }

  protected List<Index> getIndices(String tableName, boolean systemIndices, boolean onDemandIndices) throws SQLException {
    return getAllExistingIndices(tableName).stream()
            .filter(index -> {
              if (systemIndices && index instanceof SystemIndex) {
                return true;
              }
              if (onDemandIndices && index instanceof OnDemandIndex) {
                return true;
              }
              return false;
            })
            .toList();
  }

  private static final List<ScriptResourcePath> SCRIPT_RESOURCE_PATHS = List.of(
      new ScriptResourcePath("/sql", "jobs", "common"),
      new ScriptResourcePath("/jobs", "jobs")
  );

  protected DataSourceProvider getDataSourceProvider() {
    if(testDatasource == null)
      testDatasource = new PooledDataSources(
            new DatabaseSettings("testSteps")
                    .withScriptResourcePaths(SCRIPT_RESOURCE_PATHS)
                    .withApplicationName(StepTestBase.class.getSimpleName())
                    .withHost(PG_HOST)
                    .withDb(PG_DB)
                    .withUser(PG_USER)
                    .withPassword(PG_PW)
                    .withDbMaxPoolSize(2));
    return testDatasource;
  }

  protected Connection getTestDatabaseConnection() throws SQLException {
    return getDataSourceProvider().getWriter().getConnection();
  }

  protected void deleteAllJobTables(List<String> stepIds) throws SQLException {
    List<SQLQuery> dropQueries = new ArrayList<>();
    for (String stepId : stepIds) {
      dropQueries.add(new TestQueryBuilder(stepId, SCHEMA)
              .buildDropAllTemporaryTablesByStepPrefixQuery());
    }
    SQLQuery.join(dropQueries, ";").write(getDataSourceProvider());
  }

  protected void cleanS3Files(String bucket, String s3Prefix) {
    S3Client.getInstance(bucket).deleteFolder(s3Prefix).join();
  }

  protected void cleanS3Files(String s3Prefix) {
    s3Client.deleteFolder(s3Prefix).join();
  }

  protected void sendLambdaStepRequestBlock(LambdaBasedStep step, boolean simulate)
          throws IOException, InterruptedException {
    try {
      step.prepare(null, null);
      if (!step.validate())
        throw new IllegalStateException(
            "The step " + step.getGlobalStepId() + " of type " + step.getClass().getSimpleName() + " is not ready for execution yet");
    }
    catch (ValidationException e) {
      throw new RuntimeException("Validation exception: " + e.getMessage(), e);
    }

    sendLambdaStepRequest(step, START_EXECUTION, simulate);

    DataSourceProvider dsp = getDataSourceProvider();

    if(   step instanceof ExportSpaceToFiles
       || step instanceof TaskedImportFilesToSpace
       || step instanceof CountSpace
       || step instanceof BuildHashedHeadIndexes ){
      waitTillTaskItemsAreFinalized(step);
    }else{
      waitTillAllQueriesAreFinalized(step);
    }

    if (simulate)
      sendLambdaStepRequest(step, SUCCESS_CALLBACK, true);
  }

  protected void waitTillTaskItemsAreFinalized(Step step)  throws InterruptedException{
    //WORKAROUND!! To solve UPDATE_CALLBACK problem.
    //This is only working if Lambda is installed. ExportSteps are using
    //Lambda calls from db to invoke new db thread calls.
    try{
      Integer i = -1;
      //The first wait has to be long enough for the task table to exist, a missing one is read as "already finalized"
      long waitMillis = INITIAL_TASK_WAIT_MILLIS;
      long deadline = System.currentTimeMillis() + TASK_WAIT_TIMEOUT_MILLIS;
      while (i != 0) {
        if (System.currentTimeMillis() > deadline)
          throw new IllegalStateException("Step " + step.getId() + " still has " + i
              + " task items that were not finalized after " + TASK_WAIT_TIMEOUT_MILLIS + "ms");
        Thread.sleep(waitMillis);
        waitMillis = TASK_POLL_INTERVAL_MILLIS;
        SQLQuery query = new TestQueryBuilder(step.getId(), SCHEMA).buildRetrieveNumberOfNotFinalizedTasksQuery();
        i = query.run(getDataSourceProvider(), rs -> rs.next() ? rs.getInt(1) : null);
        logger.info("{} Threads are not finished!", i);
      }
    }catch (SQLException e){
      //42P01 = relation does not exist - happens if the step is already finalized
      if(!e.getSQLState().equals("42P01"))
        throw new RuntimeException(e);
    }
  }

  protected void waitTillAllQueriesAreFinalized(Step step) throws InterruptedException{
    //The first wait has to be long enough for the query to show up, an absent one is read as "already done"
    long waitMillis = INITIAL_QUERY_WAIT_MILLIS;
    long deadline = System.currentTimeMillis() + QUERY_WAIT_TIMEOUT_MILLIS;
    while (true) {
      if (System.currentTimeMillis() > deadline)
        throw new IllegalStateException("Queries of job " + step.getJobId() + " are still running after "
            + QUERY_WAIT_TIMEOUT_MILLIS + "ms");
      Thread.sleep(waitMillis);
      waitMillis = QUERY_POLL_INTERVAL_MILLIS;
      try {
        boolean running = SQLQuery.isRunning(getDataSourceProvider(), false, "jobId", step.getJobId());
        if (!running)
          break;
      }
      catch (SQLException e) {
        break;
      }
    }
  }

  protected void sendLambdaStepRequest(LambdaBasedStep step, LambdaBasedStep.LambdaStepRequest.RequestType requestType, boolean simulate)
      throws IOException {
    Map<String, Object> stepMap = step.toMap();
    stepMap.put("taskToken.$", "test123");
    stepMap.put("jobId", JOB_ID);
    LambdaBasedStep enrichedStep = XyzSerializable.fromMap(stepMap, LambdaBasedStep.class);
    LambdaBasedStep.LambdaStepRequest request = new LambdaBasedStep.LambdaStepRequest().withStep(enrichedStep).withType(requestType);

    logger.info("sendLambdaStepRequest with job-id: {}", JOB_ID);

    if (!simulate)
      invokeLambda(LAMBDA_ARN, request.toByteArray());
    else {
      OutputStream os = new ByteArrayOutputStream();
      Context ctx = new SimulatedContext("localLambda", null);
      new LambdaBasedStep.LambdaBasedStepExecutor().handleRequest(new ByteArrayInputStream(request.toByteArray()), os, ctx);
    }
  }

  private void invokeLambda(String lambdaArn, byte[] payload) {
    lambdaClient.invoke(InvokeRequest.builder()
        .functionName(lambdaArn)
        .payload(SdkBytes.fromByteArray(payload))
        .build());
  }

  //TODO: find a central place to avoid double implementation from JobPlayground
  public void uploadFiles(String jobId, int uploadFileCount, int featureCountPerFile, Format format)
      throws IOException {
    //Generate N Files with M features
    for (int i = 0; i < uploadFileCount; i++)
      uploadInputFile(jobId, ContentCreator.generateImportFileContent(featureCountPerFile), S3ContentType.APPLICATION_JSON);
  }

  public void uploadInputFile(String jobId, byte[] bytes, S3ContentType contentType) throws IOException {
    uploadFileToS3(inputS3Prefix(jobId, DEFAULT_SET_NAME) + "/" + UUID.randomUUID(), contentType, bytes, false);
  }

  protected void uploadFileToS3(String s3Key, S3ContentType contentType, byte[] data, boolean gzip) throws IOException {
    s3Client.putObject(s3Key, contentType.value, data, gzip);
  }

  /**
   * Uploads a file to another bucket than the one of the service, e.g. to provide it as a job input with InputsFromS3.
   */
  protected void uploadFileToS3(String bucket, String s3Key, S3ContentType contentType, byte[] data, boolean gzip) throws IOException {
    S3Client.getInstance(bucket).putObject(s3Key, contentType.value, data, gzip);
  }

  public void uploadOutputFile(String jobId, String stepId, String outputSetName, byte[] bytes, S3ContentType contentType) throws IOException {
    uploadFileToS3(Output.stepOutputS3Prefix(jobId, stepId, outputSetName) + "/" + UUID.randomUUID(), contentType, bytes, false);
  }

  protected List<Feature> downloadFileAndDeserializeFeatures(DownloadUrl output) throws IOException {
    logger.info("Check file: {}", output.getS3Key());
    List<Feature> features = new ArrayList<>();

    InputStream dataStream = S3Client.getInstance().streamObjectContent(output.getS3Key());

    if (output.isCompressed())
      dataStream = new GZIPInputStream(dataStream);

    try (BufferedReader reader = new BufferedReader(new InputStreamReader(dataStream))) {
      String line;

      while ((line = reader.readLine()) != null) {
        features.add(XyzSerializable.deserialize(line, Feature.class));
      }
    }
    return features;
  }

  protected List<String> listFilesNamesFromArchive(URL url, boolean isCompressed, MediaType mediaType)
          throws URISyntaxException, IOException, InterruptedException {
    List<String> fileNames = new ArrayList<>();

    logger.info("Opening URL for archive processing: {}", url);

    HttpRequest request = createHttpRequest(url, mediaType);

    HttpResponse<InputStream> response = sendHttpRequest(request);

    try (InputStream compressedStream = isCompressed ? new GZIPInputStream(response.body()) : response.body();
         InputStream bufferedStream = new BufferedInputStream(compressedStream);
         ZipInputStream zipStream = new ZipInputStream(bufferedStream)) {

      ZipEntry entry;
      while ((entry = zipStream.getNextEntry()) != null) {
        if (!entry.isDirectory()) {
          fileNames.add(entry.getName());
        }
        zipStream.closeEntry();
      }
    } catch (IOException e) {
      throw new IOException("Error occurred while reading archive", e);
    }

    return fileNames;
  }

  protected List<String> downloadArchiveContentAsText(URL url, boolean isCompressed, MediaType mediaType)
          throws URISyntaxException, IOException, InterruptedException {
    List<String> archiveLines = new ArrayList<>();

    logger.info("Opening URL for archive processing: {}", url);

    HttpRequest request = createHttpRequest(url, mediaType);

    HttpResponse<InputStream> response = sendHttpRequest(request);

    try (InputStream compressedStream = isCompressed ? new GZIPInputStream(response.body()) : response.body();
         InputStream bufferedStream = new BufferedInputStream(compressedStream);
         ZipInputStream zipStream = new ZipInputStream(bufferedStream)) {

      ZipEntry entry;
      while ((entry = zipStream.getNextEntry()) != null) {
        if (!entry.isDirectory()) {
          System.out.println("File data content: ");
          byte[] c = IOUtils.toByteArray(zipStream);
          zipStream.closeEntry();
          String fileContent = new String(c);
          archiveLines.addAll(Arrays.stream(fileContent.split("\n")).toList());
        }
        zipStream.closeEntry();
      }
    } catch (IOException e) {
      throw new IOException("Error occurred while reading archive", e);
    }

    return archiveLines;
  }

  protected List<String> downloadFileAsText(URL url, boolean isCompressed, MediaType mediaType)
      throws IOException, URISyntaxException, InterruptedException {
    List<String> fileInLines = new ArrayList<>();

    logger.info("Check file: {}", url);

    HttpRequest request = createHttpRequest(url, mediaType);

    HttpResponse<InputStream> response = sendHttpRequest(request);

    try (InputStreamReader inputStreamReader = new InputStreamReader(isCompressed ? new GZIPInputStream(response.body()) : response.body());
         BufferedReader reader = new BufferedReader(inputStreamReader)) {
      String line;

      while ((line = reader.readLine()) != null) {
        fileInLines.add(line);
      }
    }
    return fileInLines;
  }


  private HttpRequest createHttpRequest(URL url, MediaType mediaType) throws URISyntaxException {
    return HttpRequest.newBuilder()
            .uri(url.toURI())
            .header(CONTENT_TYPE, mediaType.toString())
            .method("GET", HttpRequest.BodyPublishers.noBody())
            .version(HttpClient.Version.HTTP_1_1)
            .build();
  }

  private HttpResponse<InputStream> sendHttpRequest(HttpRequest request) throws IOException, InterruptedException {
    HttpClient client = HttpClient.newBuilder().followRedirects(NORMAL).build();

    HttpResponse<InputStream> response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());

    if (response.statusCode() >= 400) {
      logger.error("Received error response from server: {}", response.statusCode());
      throw new RuntimeException("Received HTTP error response with status code: " + response.statusCode());
    }

    return response;
  }

  protected FeatureCollection readTestFeatureCollection(String filePath) throws IOException {
    return XyzSerializable.deserialize(new String(ByteStreams.toByteArray(this.getClass().getResourceAsStream(filePath))).trim(),
        FeatureCollection.class);
  }

  public enum S3ContentType {
    APPLICATION_JSON("application/json"),
    TEXT_CSV("text/csv");

    private final String value;

    S3ContentType(String value) {
      this.value = value;
    }
  }

  /**
   * Creates a connector as a copy of another one, with the provided params on top of the copied ones. The copy is adjusted to
   * pass the Hub's validation of connector definitions, which the seeded local connectors do not.
   *
   * @param sourceConnectorId The connector to copy
   * @param connectorId The ID of the new connector, also used as its param "connectorId"
   * @param paramOverrides Params to set on the copy
   */
  @SuppressWarnings("unchecked")
  protected void createConnectorCopy(String sourceConnectorId, String connectorId, Map<String, Object> paramOverrides) {
    Map<String, Object> connector;
    try {
      connector = XyzSerializable.deserialize(sendHubRequest("GET", "/connectors/" + sourceConnectorId, null).body(), Map.class);
    }
    catch (JsonProcessingException e) {
      throw new AssertionError("Unable to read connector " + sourceConnectorId, e);
    }
    connector.put("id", connectorId);
    connector.remove("owner");
    //The legacy single remote function is derived from the map of remote functions
    connector.remove("remoteFunction");
    if (connector.get("remoteFunctions") instanceof Map<?, ?> remoteFunctions)
      remoteFunctions.values().forEach(remoteFunction -> ((Map<String, Object>) remoteFunction).put("warmUp", 0));
    if (connector.get("capabilities") instanceof Map<?, ?> capabilities)
      ((Map<String, Object>) capabilities).put("maxPayloadSize", 50 * 1024 * 1024);
    if (!(connector.get("contactEmails") instanceof List<?> contactEmails) || contactEmails.isEmpty())
      connector.put("contactEmails", List.of("test@example.com"));
    Map<String, Object> params = connector.get("params") instanceof Map<?, ?> sourceParams
        ? new HashMap<>((Map<String, Object>) sourceParams) : new HashMap<>();
    params.put("connectorId", connectorId);
    params.putAll(paramOverrides);
    connector.put("params", params);
    sendHubRequest("POST", "/connectors", XyzSerializable.serialize(connector));
  }

  /**
   * Sets the provided params of a connector; the other params stay.
   */
  protected void patchConnectorParams(String connectorId, Map<String, Object> params) {
    sendHubRequest("PATCH", "/connectors/" + connectorId, XyzSerializable.serialize(Map.of("id", connectorId, "params", params)));
  }

  /**
   * Deletes a connector, if it exists.
   */
  protected void deleteConnector(String connectorId) {
    try {
      sendHubRequest("DELETE", "/connectors/" + connectorId, null);
    }
    catch (AssertionError e) {
      System.out.println("Hub Error: " + e.getMessage());
    }
  }

  /**
   * Sends a JSON request to the Hub endpoint that the steps use.
   *
   * @param path The path below the endpoint, starting with "/"
   * @param body The JSON body, or null
   * @throws AssertionError If the request failed or was answered with a status of 400 or above
   */
  protected HttpResponse<String> sendHubRequest(String method, String path, String body) {
    try {
      HttpResponse<String> response = HttpClient.newHttpClient().send(HttpRequest.newBuilder()
          .uri(URI.create(config.HUB_ENDPOINT + path))
          .header(CONTENT_TYPE, MediaType.JSON_UTF_8.toString())
          .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body))
          .version(HttpClient.Version.HTTP_1_1)
          .build(), HttpResponse.BodyHandlers.ofString());
      if (response.statusCode() >= 400)
        throw new AssertionError(method + " " + path + " answered " + response.statusCode() + ": " + response.body());
      return response;
    }
    catch (IOException e) {
      throw new AssertionError(method + " " + path + " failed", e);
    }
    catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(method + " " + path + " was interrupted", e);
    }
  }

  protected Ref resolveRef(String spaceId, Ref ref) throws WebClientException {
    return hubWebClient().resolveRef(spaceId, ref);
  }

  protected String getRootTableName(String spaceId) {
    try {
      Space space = hubWebClient().loadSpace(spaceId, true);
      Connector connector = hubWebClient().loadConnector(space.getStorage().getId());
      boolean hashedSpaceId = ConnectorParameters.fromMap(connector.params).isEnableHashedSpaceId();
      return getTableNameFromSpaceParamsOrSpaceId(space.getStorage().getParams(), space.getId(), hashedSpaceId);
    }
    catch (XyzWebClient.WebClientException e) {
      throw new AssertionError("Unable to resolve the physical table for space " + spaceId, e);
    }
  }

  protected static FeatureCollection createKnownFeatures(String prefix, int count) {
    List<Feature> features = new ArrayList<>();

    for (int i = 0; i < count; i++)
      features.add(new Feature()
              .withId(prefix + "-" + i)
              .withGeometry(new Point().withCoordinates(new PointCoordinates(8, 50, 0)))
              .withProperties(new Properties().with("test", prefix + "-" + i)));

    return new FeatureCollection().withFeatures(features);
  }

  protected static byte[] toGeoJsonLines(FeatureCollection fc) throws JsonProcessingException {
    return fc.getFeatures().stream()
            .map(f -> XyzSerializable.serialize(f))
            .collect(Collectors.joining("\n"))
            .getBytes();
  }

  private class TestQueryBuilder extends ImportQueryBuilder {
    public TestQueryBuilder(String stepId, String schema) {
      super(null, null, stepId, schema, null, null, 10);
    }

    public SQLQuery buildRetrieveNumberOfNotFinalizedTasksQuery(){
      return new SQLQuery("SELECT count(1) from ${schema}.${table} WHERE finalized = false;")
              .withVariable("schema", schema)
              .withVariable("table", getTemporaryJobTableName());
    }

    public SQLQuery buildDropAllTemporaryTablesByStepPrefixQuery() {
      SQLQuery query = new SQLQuery("""
            DO $$
            DECLARE
              r RECORD;
            BEGIN
              FOR r IN
                SELECT tablename
                  FROM pg_tables
                 WHERE schemaname = #{schema}
                   AND left(tablename, length(#{tablePrefix})) = #{tablePrefix}
              LOOP
                EXECUTE format('DROP TABLE IF EXISTS %I.%I;', #{schema}, r.tablename);
              END LOOP;
            END
            $$;
        """)
              .withNamedParameter("schema", schema)
              .withNamedParameter("tablePrefix", getTemporaryJobTableName());
      //JDBC cannot bind parameters inside a dollar-quoted DO body.
      return new SQLQuery(query.toExecutableQueryString());
    }
  }
}
