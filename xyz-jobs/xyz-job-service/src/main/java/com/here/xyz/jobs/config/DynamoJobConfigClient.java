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

package com.here.xyz.jobs.config;

import static com.here.xyz.jobs.RuntimeInfo.State.PENDING;
import static com.here.xyz.util.service.aws.dynamo.DynamoClient.queryIndex;

import com.amazonaws.services.dynamodbv2.document.Item;
import com.amazonaws.services.dynamodbv2.document.ItemUtils;
import com.amazonaws.services.dynamodbv2.document.Table;
import com.amazonaws.services.dynamodbv2.document.spec.DeleteItemSpec;
import com.amazonaws.services.dynamodbv2.document.spec.UpdateItemSpec;
import com.amazonaws.services.dynamodbv2.model.AttributeValue;
import com.amazonaws.services.dynamodbv2.model.BatchGetItemRequest;
import com.amazonaws.services.dynamodbv2.model.BatchGetItemResult;
import com.amazonaws.services.dynamodbv2.model.ConditionalCheckFailedException;
import com.amazonaws.services.dynamodbv2.model.DeleteRequest;
import com.amazonaws.services.dynamodbv2.model.KeysAndAttributes;
import com.amazonaws.services.dynamodbv2.model.PutRequest;
import com.amazonaws.services.dynamodbv2.model.WriteRequest;
import com.google.common.collect.Lists;
import com.here.xyz.XyzSerializable;
import com.here.xyz.XyzSerializable.Static;
import com.here.xyz.jobs.Job;
import com.here.xyz.jobs.PendingReason;
import com.here.xyz.jobs.RuntimeInfo.State;
import com.here.xyz.jobs.service.Config;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.util.ARN;
import com.here.xyz.util.service.aws.dynamo.DynamoClient;
import com.here.xyz.util.service.aws.dynamo.IndexDefinition;
import io.vertx.core.Future;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class DynamoJobConfigClient extends JobConfigClient {

  private static final Logger logger = LogManager.getLogger();
  //The attribute names of the job item, as in Job#toMap(Static.class)
  private static final String ACCESS_PLAN = "accessPlan";
  private static final String CALCULATED_RESOURCE_LOADS = "calculatedResourceLoads";
  private static final String TRANSIENT_REPLAN_FAILURES = "transientReplanFailures";
  public static final int MAX_RESOURCE_KEYS = 256;
  public static final IndexDefinition JOB_ID_GSI = new IndexDefinition("jobId");
  public static final IndexDefinition STATE_GSI = new IndexDefinition("state");
  public static final IndexDefinition RESOURCE_KEY_GSI = new IndexDefinition("resourceKey");
  public static final IndexDefinition SECONDARY_RESOURCE_KEY_GSI = new IndexDefinition("secondaryResourceKey");
  private final Table jobTable;
  private final Table resourceKeyTable;
  private final DynamoClient dynamoClient;
  private final StepConfigClient stepConfigClient;

  public DynamoJobConfigClient(String tableArn, String resourceKeysTableArn, String stepConfigsTableArn) {
    this(tableArn, resourceKeysTableArn, new StepConfigClient(stepConfigsTableArn));
  }

  DynamoJobConfigClient(String tableArn, String resourceKeysTableArn, StepConfigClient stepConfigClient) {
    dynamoClient = new DynamoClient(tableArn, null);
    logger.debug("Instantiating a reference to Dynamo Table {}", dynamoClient.tableName);
    jobTable = dynamoClient.db.getTable(dynamoClient.tableName);
    resourceKeyTable = dynamoClient.db.getTable(new ARN(resourceKeysTableArn).getResourceWithoutType());
    this.stepConfigClient = stepConfigClient;
  }

  public static class Provider extends JobConfigClient.Provider {
    @Override
    public boolean chooseMe() {
      return !"test".equals(System.getProperty("scope"));
    }

    @Override
    protected JobConfigClient getInstance() {
      if (Config.instance == null || Config.instance.JOBS_DYNAMODB_TABLE_ARN == null || Config.instance.RESOURCE_KEYS_DYNAMODB_TABLE_ARN == null || Config.instance.STEPS_DYNAMODB_TABLE_ARN == null)
        throw new NullPointerException("One or more required Config variables are not defined");
      return new DynamoJobConfigClient(Config.instance.JOBS_DYNAMODB_TABLE_ARN, Config.instance.RESOURCE_KEYS_DYNAMODB_TABLE_ARN,
          Config.instance.STEPS_DYNAMODB_TABLE_ARN);
    }
  }

  @Override
  public Future<Job> loadJob(String jobId) {
    return dynamoClient.executeQueryAsync(() -> {
      Item jobItem = jobTable.getItem("id", jobId);
      return jobItem != null ? deserializeJob(jobItem.asMap()) : null;
    });
  }

  @Override
  public Future<List<Job>> loadJobs() {
    return dynamoClient.executeQueryAsync(() -> {
      List<Job> jobs = new LinkedList<>();
      jobTable.scan()
          .pages()
          .forEach(page -> page.forEach(jobItem -> addIfDeserializable(jobs, jobItem.asMap())));
      return jobs;
    });
  }

  @Override
  public Future<List<Job>> loadJobs(FilteredValues<Long> newerThan, FilteredValues<Long> olderThan, FilteredValues<String> sourceTypes,
      FilteredValues<String> targetTypes, FilteredValues<String> processTypes, FilteredValues<String> resourceKeys,
      FilteredValues<State> stateTypes) {
    List<Job> jobs = new LinkedList<>();

    List<String> filters = new ArrayList<>();
    Map<String, String> attrNames = new HashMap<>();
    Map<String, Object> attrValues = new HashMap<>();

    // --- createdAt special case ---
    if (newerThan != null && !newerThan.values().isEmpty())
      addCreatedAtCondition(newerThan, filters, attrNames, attrValues);
    if (olderThan != null && !olderThan.values().isEmpty())
      addCreatedAtCondition(new FilteredValues<>(false, olderThan.values()), filters, attrNames, attrValues);

    // --- IN / NOT IN filters ---
    Optional.ofNullable(buildInFilter("source.type", sourceTypes, attrNames, attrValues)).ifPresent(filters::add);
    Optional.ofNullable(buildInFilter("target.type", targetTypes, attrNames, attrValues)).ifPresent(filters::add);
    Optional.ofNullable(buildInFilter("process.type", processTypes, attrNames, attrValues)).ifPresent(filters::add);
    Optional.ofNullable(buildInFilter("status.state", stateTypes, attrNames, attrValues)).ifPresent(filters::add);

    // --- resourceKeys: contains / NOT contains ---
    if (resourceKeys != null && !resourceKeys.values().isEmpty()) {
      List<String> subFilters = new ArrayList<>();
      int i = 0;

      for (String key : resourceKeys.values()) {
        String paramKey = ":rk" + i++;
        attrValues.put(paramKey, key);
        subFilters.add("contains(#resourceKeys, " + paramKey + ")");
      }

      attrNames.put("#resourceKeys", "resourceKeys");

      if (resourceKeys.include())
        filters.add("(" + String.join(" OR ", subFilters) + ")");
      else
        filters.add("(" + subFilters.stream().map(f -> "NOT " + f).collect(Collectors.joining(" AND ")) + ")");
    }

    String filterExpr = filters.isEmpty() ? null : String.join(" AND ", filters);
    if (attrNames.isEmpty())
      attrNames = null;
    if (attrValues.isEmpty())
      attrValues = null;

    jobTable.scan(filterExpr, attrNames, attrValues)
        .pages()
        .forEach(page -> page.forEach(item -> addIfDeserializable(jobs, item.asMap())));

    return Future.succeededFuture(jobs);
  }

  private static void addCreatedAtCondition(FilteredValues<Long> newerThan, List<String> filters, Map<String, String> attrNames,
      Map<String, Object> attrValues) {
    Long ts = newerThan.values().iterator().next(); // Only use one timestamp
    long createdAtFilterCounter = filters.stream().filter(f -> f.contains("#createdAt")).count();
    String timestampPlaceholder = ":ts" + createdAtFilterCounter;
    filters.add("#createdAt " + (newerThan.include() ? ">" : "<=") + " " + timestampPlaceholder);
    attrNames.put("#createdAt", "createdAt");
    attrValues.put(timestampPlaceholder, ts);
  }

  private String buildInFilter(String fieldPath, FilteredValues<?> fv,
                               Map<String, String> attrNames, Map<String, Object> attrValues) {
    if (fv == null || fv.values().isEmpty()) return null;

    String[] parts = fieldPath.split("\\.");
    StringBuilder fieldExpr = new StringBuilder();
    for (String part : parts) {
      String key = "#" + part;
      fieldExpr.append(key).append(".");
      attrNames.put(key, part);
    }
    fieldExpr.setLength(fieldExpr.length() - 1); // Remove trailing dot
    String fieldRef = fieldExpr.toString();

    List<String> conditions = new ArrayList<>();

    for (Object val : fv.values()) {
      String paramKey = ":" + parts[parts.length - 1] + UUID.randomUUID().toString().substring(0,5);
      attrValues.put(paramKey, val instanceof Enum<?> e ? e.name() : val);

      if (fv.include()) {
        conditions.add(paramKey);
      } else {
        conditions.add(fieldRef + " <> " + paramKey);
      }
    }

    return fv.include()
            ? fieldRef + " IN (" + String.join(", ", conditions) + ")"
            : String.join(" AND ", conditions);
  }

  @Override
  public Future<List<Job>> loadJobs(State state) {
    return dynamoClient.executeQueryAsync(() -> queryIndex(jobTable, STATE_GSI, state.toString())
        .stream()
        .map(jobItem -> deserializeListedJob(jobItem.asMap()))
        .filter(Objects::nonNull)
        .toList());
  }

  @Override
  public Future<Set<Job>> loadJobsByPrimaryResourceKey(String resourceKey) {
    if (resourceKey == null)
      return Future.succeededFuture(Set.of());

    return dynamoClient.executeQueryAsync(() -> queryIndex(jobTable, RESOURCE_KEY_GSI, resourceKey)
            .stream()
            .map(jobItem -> deserializeListedJob(jobItem.asMap()))
            .filter(Objects::nonNull)
            .collect(Collectors.toSet()));
  }

  @Override
  public Future<Set<Job>> loadJobsByPrimaryResourceKey(String resourceKey, FilteredValues<State> states) {
    if (resourceKey == null)
      return Future.succeededFuture(Set.of());

    //Filter by state before loading the steps, so that steps are only loaded for the returned jobs
    return dynamoClient.executeQueryAsync(() -> queryIndex(jobTable, RESOURCE_KEY_GSI, resourceKey)
        .stream()
        .map(jobItem -> deserializeJobIfMatching(jobItem.asMap(), job -> matchesFilteredValues(states, job.getStatus().getState()),
            true))
        .filter(Objects::nonNull)
        .collect(Collectors.toSet()));
  }

  @Override
  public Future<List<Job>> loadJobs(String resourceKey, State state) {
    if (resourceKey != null)
      return loadJobs(Set.of(resourceKey), state).map(jobs -> jobs.stream().toList());
    else if (state != null)
      return loadJobs(state);
    else
      return loadJobs();
  }

  @Override
  public Future<Set<Job>> loadJobs(Set<String> resourceKeys, State state) {
    return loadJobs(resourceKeys, hasState(state), true);
  }

  @Override
  public Future<Set<Job>> loadJobsWithoutSteps(Set<String> resourceKeys, State state) {
    return loadJobs(resourceKeys, hasState(state), false);
  }

  private static Predicate<Job> hasState(State state) {
    return job -> state == null || job.getStatus().getState() == state;
  }

  //TODO: Remove resourceKey GSIs after migration

  /**
   * Loads all jobs related to any of the specified resource keys that match the filter.
   * The filter is applied to the job without its steps, so the steps are only loaded for jobs that are actually returned.
   *
   * @param resourceKeys The resource keys for which to load the jobs
   * @param filter The filter to apply to the jobs (the jobs' steps are not available to it)
   * @param withSteps Whether to load the steps of the returned jobs
   * @return The matching jobs
   */
  private Future<Set<Job>> loadJobs(Set<String> resourceKeys, Predicate<Job> filter, boolean withSteps) {
    return findJobIds(resourceKeys).compose(jobIds -> {

      //Do parallel batch request to dynamo in case more than 100 job IDs
      List<List<String>> batchedJobIds = Lists.partition(jobIds.stream().toList(), 100);
      List<Future<Set<Job>>> futureList = new ArrayList<>();
      for (List<String> batch : batchedJobIds) {
        futureList.add(batchLoadJobsById(batch, filter, withSteps));
      }

      return Future.all(futureList)
              .map(cf -> cf.list().stream()
                      .flatMap(set -> ((Set<Job>) set).stream())
                      .collect(Collectors.toSet()));
    });
  }

  private Future<Set<Job>> batchLoadJobsById(List<String> jobIds, Predicate<Job> filter, boolean withSteps) {
    if(jobIds == null || jobIds.isEmpty())
      return Future.succeededFuture(Set.of());

    return dynamoClient.executeQueryAsync(() -> {
      List<Map<String, AttributeValue>> requestKeys = jobIds.stream()
          .map(jobId -> Map.of("id", new AttributeValue().withS(jobId)))
          .toList();
      BatchGetItemRequest request = new BatchGetItemRequest()
          .withRequestItems(Map.of(jobTable.getTableName(), new KeysAndAttributes().withKeys(requestKeys)));
      BatchGetItemResult result = dynamoClient.client.batchGetItem(request);

      if (!result.getUnprocessedKeys().isEmpty())
        //TODO: Need to implement retry / paging in this case?
        throw new RuntimeException("Error while batch loading jobs. Some Items were not processed. Requested IDs: "
            + String.join(", ", jobIds));

      List<Map<String, AttributeValue>> rawItems = result.getResponses().get(jobTable.getTableName());

      return ItemUtils.toItemList(rawItems).stream()
          .map(jobItem -> deserializeJobIfMatching(jobItem.asMap(), filter, withSteps))
          .filter(Objects::nonNull)
          .collect(Collectors.toSet());
    });
  }

  /**
   * Returns the IDs of all jobs that are related to any of the specified resource keys.
   * @param resourceKeys The resource keys for which to find the job IDs
   * @return A set of job IDs
   */
  private Future<Set<String>> findJobIds(Set<String> resourceKeys) {
    //Run the queries for all resource keys in parallel
    List<Future<Set<String>>> bwcLoaded = resourceKeys.stream().map(resourceKey -> loadJobIdsByResourceKeyBWC(resourceKey)).toList();
    List<Future<Set<String>>> newStyle = resourceKeys.stream().map(resourceKey -> findJobIds(resourceKey)).toList();
    List<Future<Set<String>>> combined = new ArrayList<>();
    combined.addAll(bwcLoaded);
    combined.addAll(newStyle);

    return Future.all(combined)
        .map(cf -> cf.list().stream()
            .flatMap(set -> ((Set<String>) set).stream())
            .collect(Collectors.toSet()));
  }

  @Deprecated
  private Future<Set<String>> loadJobIdsByResourceKeyBWC(String resourceKey) {
    return dynamoClient.executeQueryAsync(() -> {
      Set<String> jobs = new HashSet<>();
      jobs.addAll(queryIndex(jobTable, RESOURCE_KEY_GSI, resourceKey).stream().map(item -> item.getString("id"))
          .collect(Collectors.toSet()));
      jobs.addAll(queryIndex(jobTable, SECONDARY_RESOURCE_KEY_GSI, resourceKey).stream().map(item -> item.getString("id"))
          .collect(Collectors.toSet()));
      return jobs;
    });
  }


  /**
   * Returns the IDs of all jobs that are related to the specified resource key.
   * @param resourceKey The resource key for which to find the job IDs
   * @return A set of job IDs
   */
  private Future<Set<String>> findJobIds(String resourceKey) {
    return dynamoClient.executeQueryAsync(() -> {
      Set<String> jobIds = new HashSet<>();
      resourceKeyTable.query("resourceKey", resourceKey)
          .pages()
          .forEach(page -> page.forEach(relationItem -> jobIds.add(relationItem.getString("jobId"))));
      return jobIds;
    });
  }

  @Override
  public Future<Void> storeJob(Job job) {
    return dynamoClient.executeQueryAsync(() -> {
      long keepUntil = job.getKeepUntil() / 1000;
      if (job.getSteps() != null)
        stepConfigClient.storeSteps(job.getSteps().stepStream().map(step -> (Step<?>) step).collect(Collectors.toList()), keepUntil);
      batchWriteResourceKeys(job.getId(), job.getResourceKeys(), keepUntil);
      //TODO: Ensure that concurrent writes do not produce invalid state-transitions using atomic writes
      jobTable.putItem(convertJobToItem(job));
      return null;
    });
  }

  private void batchWriteResourceKeys(String jobId, Set<String> resourceKeys, long keepUntil) {
    if (resourceKeys.size() > MAX_RESOURCE_KEYS)
      throw new RuntimeException("Resource keys exceeds maximum allowed size of " + MAX_RESOURCE_KEYS);

    List<WriteRequest> writeRequests = resourceKeys.stream()
        .map(resourceKey -> new WriteRequest(new PutRequest(Map.of(
            "resourceKey", new AttributeValue().withS(resourceKey),
            "jobId", new AttributeValue().withS(jobId),
            "keepUntil", new AttributeValue().withN(Long.toString(keepUntil))
        ))))
        .toList();

    dynamoClient.batchWrite(resourceKeyTable.getTableName(), writeRequests);
  }

  @Override
  public Future<Void> updateState(Job job, State expectedPreviousState) {
    if (expectedPreviousState == job.getStatus().getState())
      //Nothing to do
      return Future.succeededFuture();

    return dynamoClient.executeQueryAsync(() -> {
      jobTable.updateItem(new UpdateItemSpec()
          .withPrimaryKey("id", job.getId())
          .withUpdateExpression("SET #state = :newState")
          .withConditionExpression("#state = :oldState")
          .withNameMap(Map.of("#state", "status.state"))
          .withValueMap(Map.of(":newState", job.getStatus().getState().toString(), ":oldState", expectedPreviousState.toString())));
      return null;
    });
  }

  @Override
  public Future<Void> updateStatus(Job job, State expectedPreviousState) {
    return dynamoClient.executeQueryAsync(() -> {
      final Map<String, String> nameMap = Map.of("#status", "status", "#state", "state");
      final Map<String, Object> valueMap = new HashMap<>(Map.of(":newStatus", job.getStatus().toMap(), ":newState",
          job.getStatus().getState().toString()));
      final UpdateItemSpec updateItemSpec = new UpdateItemSpec()
          .withPrimaryKey("id", job.getId())
          .withUpdateExpression("SET #status = :newStatus, #state = :newState")
          .withNameMap(nameMap)
          .withValueMap(valueMap);

      if (expectedPreviousState != null) {
        //TODO: Allow multiple expected previous states?
        valueMap.put(":oldState", expectedPreviousState.toString());
        updateItemSpec.withConditionExpression("#state = :oldState")
            .withValueMap(valueMap);
      }

      jobTable.updateItem(updateItemSpec);
      return null;
    });
  }

  @Override
  public Future<Void> updateStatusAndAccessPlan(Job job, State expectedPreviousState) {
    return dynamoClient.executeQueryAsync(() -> {
      //The same attribute values as in the item that is written by storeJob()
      final Map<String, Object> jobItemData = job.toMap(Static.class);
      final Map<String, String> nameMap = Map.of("#status", "status", "#state", "state", "#accessPlan", ACCESS_PLAN,
          "#loads", CALCULATED_RESOURCE_LOADS);
      final Map<String, Object> valueMap = new HashMap<>(Map.of(":newStatus", job.getStatus().toMap(), ":newState",
          job.getStatus().getState().toString()));
      final List<String> setActions = new ArrayList<>(List.of("#status = :newStatus", "#state = :newState"));
      final List<String> removeActions = new ArrayList<>();
      if (jobItemData.get(ACCESS_PLAN) != null) {
        setActions.add("#accessPlan = :accessPlan");
        valueMap.put(":accessPlan", jobItemData.get(ACCESS_PLAN));
      }
      else
        removeActions.add("#accessPlan");
      if (jobItemData.get(CALCULATED_RESOURCE_LOADS) != null) {
        setActions.add("#loads = :loads");
        valueMap.put(":loads", jobItemData.get(CALCULATED_RESOURCE_LOADS));
      }
      else
        removeActions.add("#loads");
      final UpdateItemSpec updateItemSpec = new UpdateItemSpec()
          .withPrimaryKey("id", job.getId())
          .withUpdateExpression("SET " + String.join(", ", setActions)
              + (removeActions.isEmpty() ? "" : " REMOVE " + String.join(", ", removeActions)))
          .withNameMap(nameMap);
      if (expectedPreviousState != null) {
        valueMap.put(":oldState", expectedPreviousState.toString());
        updateItemSpec.withConditionExpression("#state = :oldState");
      }
      updateItemSpec.withValueMap(valueMap);
      jobTable.updateItem(updateItemSpec);
      return null;
    });
  }

  @Override
  public Future<Void> updatePendingReason(Job job, PendingReason pendingReason) {
    return dynamoClient.executeQueryAsync(() -> {
      final Map<String, Object> valueMap = new HashMap<>(Map.of(":pending", PENDING.toString()));
      if (pendingReason != null)
        valueMap.put(":reason", pendingReason.toMap());
      jobTable.updateItem(new UpdateItemSpec()
          .withPrimaryKey("id", job.getId())
          .withUpdateExpression(pendingReason != null ? "SET #status.#pendingReason = :reason" : "REMOVE #status.#pendingReason")
          .withConditionExpression("#state = :pending")
          .withNameMap(Map.of("#status", "status", "#pendingReason", "pendingReason", "#state", "state"))
          .withValueMap(valueMap));
      return null;
    });
  }

  @Override
  public Future<Void> updatePendingReasonAndAccessPlan(Job job, PendingReason pendingReason) {
    return dynamoClient.executeQueryAsync(() -> {
      //The same attribute value as in the item that is written by storeJob()
      final Object accessPlan = job.toMap(Static.class).get(ACCESS_PLAN);
      final Map<String, Object> valueMap = new HashMap<>(Map.of(":pending", PENDING.toString(), ":reason", pendingReason.toMap()));
      if (accessPlan != null)
        valueMap.put(":accessPlan", accessPlan);
      jobTable.updateItem(new UpdateItemSpec()
          .withPrimaryKey("id", job.getId())
          .withUpdateExpression("SET #status.#pendingReason = :reason"
              + (accessPlan != null ? ", #accessPlan = :accessPlan" : " REMOVE #accessPlan"))
          .withConditionExpression("#state = :pending")
          .withNameMap(Map.of("#status", "status", "#pendingReason", "pendingReason", "#state", "state", "#accessPlan", ACCESS_PLAN))
          .withValueMap(valueMap));
      return null;
    });
  }

  @Override
  public Future<Void> updateTransientReplanFailures(Job job, int transientReplanFailures) {
    return dynamoClient.executeQueryAsync(() -> {
      final Map<String, Object> valueMap = new HashMap<>(Map.of(":pending", PENDING.toString()));
      if (transientReplanFailures != 0)
        valueMap.put(":failures", transientReplanFailures);
      jobTable.updateItem(new UpdateItemSpec()
          .withPrimaryKey("id", job.getId())
          .withUpdateExpression(transientReplanFailures != 0 ? "SET #failures = :failures" : "REMOVE #failures")
          .withConditionExpression("#state = :pending")
          .withNameMap(Map.of("#failures", TRANSIENT_REPLAN_FAILURES, "#state", "state"))
          .withValueMap(valueMap));
      return null;
    });
  }

  /**
   * Persists a single step. With the split, step configs live in the step-config table, so this writes just the one step item (via
   * {@link StepConfigClient#storeStep}) instead of updating a nested path inside the job item; the "don't overwrite a final step" guard is
   * applied on the step item itself.
   */
  @Override
  public Future<Void> updateStep(Job job, Step<?> newStep) {
    return dynamoClient.executeQueryAsync(() -> {
      try {
        stepConfigClient.storeStep(newStep, job.getKeepUntil() / 1000);
      }
      catch (ConditionalCheckFailedException e) {
        //E.g., an update that was sent before the final one, but arrived after it
        logger.info("[{}] Ignored the update of the step to state {}, because the step is in a final state already.",
            newStep.getGlobalStepId(), newStep.getStatus().getState());
      }
      catch (Exception e) {
        logger.error(e);
      }
      return null;
    });
  }

  /**
   * Loads a single step directly from the step-config table by {@code jobId} + {@code stepId} (a single {@code getItem}).
   */
  @Override
  public Future<Step> loadStep(String jobId, String stepId) {
    return dynamoClient.executeQueryAsync(() -> {
      StepConfigClient.StepConfig stepConfig = stepConfigClient.loadStep(jobId, stepId);
      return stepConfig == null ? null : XyzSerializable.fromMap(stepConfig.getStep(), Step.class);
    });
  }

  private Item convertJobToItem(Job job) {
    Map<String, Object> jobItemData = job.toMap(Static.class);
    jobItemData.put("keepUntil", job.getKeepUntil() / 1000);
    jobItemData.put("state", job.getStatus().getState().toString());
    //Replace the embedded step configs in the step graph with {"$ref": stepId} placeholders
    if (jobItemData.get("steps") != null)
      jobItemData.put("steps", StepGraphReferences.reference(jobItemData.get("steps")));
    return Item.fromMap(jobItemData);
  }

  private Job deserializeJob(Map<String, Object> jobItem) {
    Object steps = jobItem.get("steps");
    if (StepGraphReferences.containsRef(steps)) {
      Map<String, Map<String, Object>> stepsById = stepConfigClient.loadStepsForJob((String) jobItem.get("id")).stream()
          .collect(Collectors.toMap(StepConfigClient.StepConfig::getId, StepConfigClient.StepConfig::getStep));
      jobItem.put("steps", StepGraphReferences.dereference(steps, stepsById));
    }
    return XyzSerializable.fromMap(jobItem, Job.class);
  }

  /**
   * Deserializes the job item without its step graph ({@link Job#getSteps()} is {@code null}).
   * No query to the step table is performed. The provided job item is not modified.
   */
  private static Job deserializeJobWithoutSteps(Map<String, Object> jobItem) {
    Map<String, Object> jobItemWithoutSteps = new HashMap<>(jobItem);
    jobItemWithoutSteps.remove("steps");
    return XyzSerializable.fromMap(jobItemWithoutSteps, Job.class);
  }

  /**
   * Applies the filter to the job item without its steps and only loads the steps (if requested) if the job matches.
   * A job item that can not be deserialized is skipped, see {@link #deserializeListedJob(Map)}.
   *
   * @return The job or {@code null} if it does not match the filter or can not be deserialized
   */
  private Job deserializeJobIfMatching(Map<String, Object> jobItem, Predicate<Job> filter, boolean withSteps) {
    try {
      Job jobWithoutSteps = deserializeJobWithoutSteps(jobItem);
      if (!filter.test(jobWithoutSteps))
        return null;
      return withSteps ? deserializeJob(jobItem) : jobWithoutSteps;
    }
    catch (IllegalArgumentException | IllegalStateException e) {
      logSkippedJob(jobItem, e);
      return null;
    }
  }

  /**
   * Deserializes a job item of a job listing.
   * A job item that can not be deserialized (e.g. an unknown type or a missing step config) is logged and skipped, so that one broken
   * job does not make the whole listing fail. Errors when accessing DynamoDB are not caught.
   *
   * @return The job or {@code null} if the job item can not be deserialized
   */
  private Job deserializeListedJob(Map<String, Object> jobItem) {
    try {
      return deserializeJob(jobItem);
    }
    catch (IllegalArgumentException | IllegalStateException e) {
      logSkippedJob(jobItem, e);
      return null;
    }
  }

  private void addIfDeserializable(List<Job> jobs, Map<String, Object> jobItem) {
    Job job = deserializeListedJob(jobItem);
    if (job != null)
      jobs.add(job);
  }

  private static void logSkippedJob(Map<String, Object> jobItem, Exception e) {
    logger.error("Skipping job {} in the job listing, its job item can not be deserialized.", jobItem.get("id"), e);
  }

  @Override
  public Future<Job> hydrateJob(Map<String, Object> jobItem) {
    return dynamoClient.executeQueryAsync(() -> deserializeJob(jobItem));
  }

  @Override
  public Future<Void> deleteJob(String jobId) {
    return dynamoClient.executeQueryAsync(() -> {
      jobTable.deleteItem(new DeleteItemSpec().withPrimaryKey("id", jobId));
      deleteResourceKeys(jobId);
      stepConfigClient.deleteSteps(jobId);
      return null;
    });
  }

  /**
   * Deletes the separately-stored step configs of a job. Used by {@link com.here.xyz.jobs.Job#deleteJobResources()}
   * on the TTL/expiration path.
   */
  @Override
  public Future<Void> deleteStepConfigs(String jobId) {
    return dynamoClient.executeQueryAsync(() -> {
      stepConfigClient.deleteSteps(jobId);
      return null;
    });
  }

  @Override
  public Future<Void> deleteStepConfigs(String jobId, List<String> stepIds) {
    return dynamoClient.executeQueryAsync(() -> {
      stepConfigClient.deleteSteps(jobId, stepIds);
      return null;
    });
  }

  private void deleteResourceKeys(String jobId) {
    deleteResourceKeys(jobId, loadAllResourceKeys(jobId));
  }

  private Set<String> loadAllResourceKeys(String jobId) {
    return queryIndex(resourceKeyTable, JOB_ID_GSI, jobId)
        .stream()
        .map(resourceKeyItem -> resourceKeyItem.getString("resourceKey"))
        .collect(Collectors.toSet());
  }

  private void deleteResourceKeys(String jobId, Set<String> resourceKeys) {
    List<WriteRequest> writeRequests = resourceKeys.stream()
        .map(resourceKey -> new WriteRequest(new DeleteRequest(Map.of(
            "resourceKey", new AttributeValue().withS(resourceKey),
            "jobId", new AttributeValue().withS(jobId)
        ))))
        .toList();

    dynamoClient.batchWrite(resourceKeyTable.getTableName(), writeRequests);
  }

  @Override
  public Future<Void> init() {
    if (dynamoClient.isLocal()) {
      logger.info("DynamoDB running locally, initializing Jobs table.");
      try {
        List<IndexDefinition> indexes = List.of(
            RESOURCE_KEY_GSI, //TODO: Remove
            STATE_GSI,
            SECONDARY_RESOURCE_KEY_GSI //TODO: Remove
        );
        dynamoClient.createTable(jobTable.getTableName(), "id:S,resourceKey:S,secondaryResourceKey:S,state:S", "id", indexes,
            "keepUntil");
        dynamoClient.createTable(resourceKeyTable.getTableName(), "resourceKey:S,jobId:S", "resourceKey,jobId",
            List.of(JOB_ID_GSI), "keepUntil");
        stepConfigClient.initLocalTable();
        //TODO: Register a dynamo stream (in local dynamodb) to ensure we're getting informed when a job expires
      }
      catch (Exception e) {
        logger.error("Failure during creating table on " + getClass().getSimpleName() + "#init()", e);
        return Future.failedFuture(e);
      }
    }
    return Future.succeededFuture();
  }
}
