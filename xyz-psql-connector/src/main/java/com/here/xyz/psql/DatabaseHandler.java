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

package com.here.xyz.psql;

import static com.here.xyz.events.ContextAwareEvent.SpaceContext.DEFAULT;
import static com.here.xyz.models.hub.Ref.HEAD;
import static com.here.xyz.models.hub.Space.DEFAULT_VERSIONS_TO_KEEP;
import static com.here.xyz.models.hub.Space.TABLE_NAME;
import static com.here.xyz.psql.DatabaseWriter.ModificationType.DELETE;
import static com.here.xyz.psql.DatabaseWriter.ModificationType.INSERT;
import static com.here.xyz.psql.DatabaseWriter.ModificationType.UPDATE;
import static com.here.xyz.psql.query.ExtendedSpace.getBaseVersion;
import static com.here.xyz.psql.query.XyzEventBasedQueryRunner.readTableFromEvent;
import static com.here.xyz.responses.XyzError.EXCEPTION;
import static com.here.xyz.responses.XyzError.NOT_IMPLEMENTED;
import static com.here.xyz.responses.XyzError.TIMEOUT;
import static com.here.xyz.util.db.pg.LockHelper.advisoryLock;
import static com.here.xyz.util.db.pg.LockHelper.advisoryUnlock;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.PARTITION_SIZE;

import com.amazonaws.services.lambda.runtime.Context;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.here.xyz.connectors.ErrorResponseException;
import com.here.xyz.connectors.StorageConnector;
import com.here.xyz.events.Event;
import com.here.xyz.events.GetFeaturesByIdEvent;
import com.here.xyz.events.ModifyFeaturesEvent;
import com.here.xyz.models.geojson.implementation.Feature;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.models.geojson.implementation.Properties;
import com.here.xyz.models.geojson.implementation.XyzNamespace;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.psql.query.GetFeatureIds;
import com.here.xyz.psql.query.GetFeaturesById;
import com.here.xyz.psql.query.helpers.FetchExistingIds;
import com.here.xyz.psql.query.helpers.FetchExistingIds.FetchIdsInput;
import com.here.xyz.psql.query.helpers.versioning.GetNextVersion;
import com.here.xyz.responses.ErrorResponse;
import com.here.xyz.responses.XyzError;
import com.here.xyz.responses.XyzResponse;
import com.here.xyz.util.Random;
import com.here.xyz.util.db.ConnectorParameters;
import com.here.xyz.util.db.ECPSTool;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.datasource.CachedPooledDataSources;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import com.here.xyz.util.db.datasource.DatabaseSettings;
import com.here.xyz.util.db.datasource.DatabaseSettings.ScriptResourcePath;
import com.here.xyz.util.db.pg.LazySpaceTables;
import com.here.xyz.util.db.pg.MaterializationTimeoutException;
import com.here.xyz.util.db.pg.ReservedTableNameException;
import com.here.xyz.util.db.pg.TemplateUnavailableException;
import com.here.xyz.util.db.pg.XyzSpaceTableHelper;
import com.here.xyz.util.runtime.FunctionRuntime;
import com.here.xyz.util.runtime.LambdaFunctionRuntime;
import java.sql.BatchUpdateException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import net.jodah.expiringmap.ExpirationPolicy;
import net.jodah.expiringmap.ExpiringMap;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public abstract class DatabaseHandler extends StorageConnector {
    //TODO - set scriptResourcePath if ext & h3 functions should get installed here.
    private static final List<ScriptResourcePath> SCRIPT_RESOURCE_PATHS = List.of(new ScriptResourcePath("/sql", "hub", "common"));
    public static final String ECPS_PHRASE = "ECPS_PHRASE";
    private static final Logger logger = LogManager.getLogger(DatabaseHandler.class);

    /**
     * Lambda Execution Time = 25s. We are actively canceling queries after STATEMENT_TIMEOUT_SECONDS
     * So if we receive a timeout prior 25s-STATEMENT_TIMEOUT_SECONDS the cancellation comes from
     * outside.
     **/
    static final int MIN_REMAINING_TIME_FOR_RETRY_SECONDS = 3;

    private static final String NO_TIME_LEFT_SQL_STATE = "54000";
    private static final String DUPLICATE_TABLE_SQL_STATE = "42P07";

    private static String INCLUDE_OLD_STATES = "includeOldStates"; // read from event params

    private boolean retryAttempted;
    private boolean missingPartitionRecoveryAttempted;

    void reset() {
        //Clear the data sources cache
        CachedPooledDataSources.invalidateCache();
        retryAttempted = false;
        missingPartitionRecoveryAttempted = false;
    }

    protected DataSourceProvider dataSourceProvider;
    protected DatabaseSettings dbSettings;
    private LazyTableResolver resolver = new LazyTableResolver(() -> dataSourceProvider, this::lazyTablesSupported,
        () -> traceItem == null ? null : traceItem.getConnectorId());

    @Override
    protected void initialize(Event event) {
        String connectorId = traceItem.getConnectorId();
        ConnectorParameters connectorParams = ConnectorParameters.fromEvent(event);

        //Decrypt the ECPS into an instance of DatabaseSettings
        dbSettings = new DatabaseSettings(connectorId,
            ECPSTool.decryptToMap(FunctionRuntime.getInstance().getEnvironmentVariable(ECPS_PHRASE), connectorParams.getEcps()))
            .withApplicationName(FunctionRuntime.getInstance().getApplicationName())
            .withScriptResourcePaths(SCRIPT_RESOURCE_PATHS)
            //The script check of the data source provider installs the empty-space template, also for read-only connectors
            .withEmptySpaceTemplate(lazyTablesSupported());

        applyConnectionPoolParams(dbSettings, connectorParams);
        //Bounds the script check of this connector, including the installation of the empty-space template
        if (connectorParams.getScriptInstallTimeoutSeconds() > 0)
            dbSettings.withScriptInstallTimeoutSeconds(connectorParams.getScriptInstallTimeoutSeconds());

        initialize(dbSettings, null);
    }

    @Override
    public XyzResponse processEvent(Event event) throws Exception {
        //No lazy level, a connector without lazy tables or no event: one map lookup and no database access
        if (!resolver.isActive(event))
            return super.processEvent(event);
        resolver.beginEvent();
        XyzResponse shortCircuit = prepareMapped(event);
        if (shortCircuit != null)
            return shortCircuit;
        try {
            return resolver.reportMaterialized(event, super.processEvent(event));
        }
        catch (ErrorResponseException e) {
            //A table dropped since it was cached, or a relation a replica does not have yet: check again on the writer, once
            if (!resolver.isSafetyNetCase(event, e))
                throw e;
            resolver.prepareRetry(event);
            //The second dispatch gets the internal retry of the legacy writer like any event, the first one may have used it up
            retryAttempted = false;
            shortCircuit = prepareMapped(event);
            return shortCircuit != null ? shortCircuit : resolver.reportMaterialized(event, super.processEvent(event));
        }
    }

    /**
     * Runs the preparation of the lazy levels and maps its errors, because it runs outside the error handling of the event
     * processing.
     */
    XyzResponse prepareMapped(Event event) throws Exception {
        try {
            return resolver.prepare(event);
        }
        catch (MaterializationTimeoutException e) {
            throw new ErrorResponseException(TIMEOUT, "Materialization of the space table timed out, retry is safe", e);
        }
        catch (ReservedTableNameException e) {
            throw new ErrorResponseException(EXCEPTION, "Internal error: reserved table name", e);
        }
        catch (TemplateUnavailableException e) {
            throw new ErrorResponseException(EXCEPTION, "Empty-space template missing or not identical on the database", e);
        }
        catch (ErrorResponseException e) {
            throw e;
        }
        catch (Exception e) {
            //An SQLException is mapped by checkSQLException, everything else is rethrown
            handleProcessingException(e, event);
            throw e;
        }
    }

    LazyTableResolver getResolver() {
        return resolver;
    }

    void setResolver(LazyTableResolver resolver) {
        this.resolver = resolver;
    }

    /**
     * Applies the pool sizing from the connector params, taking precedence over the deprecated
     * PSQL_MAX_CONN ECPS setting. A Lambda container serves one invocation, so its default stays 1.
     */
    private static void applyConnectionPoolParams(DatabaseSettings dbSettings, ConnectorParameters connectorParams) {
        if (connectorParams.getDbMaxPoolSize() > 0)
            dbSettings.withDbMaxPoolSize(connectorParams.getDbMaxPoolSize());
    }

    public void initialize(DatabaseSettings dbSettings, Context context) {
        if(context != null) {
            new LambdaFunctionRuntime(context, null);
        }

        if(dbSettings == null)
            throw new NullPointerException("dbSettings cannot be null");

        if(dataSourceProvider ==  null) {
            if(dbSettings.getScriptResourcePaths() == null || dbSettings.getScriptResourcePaths().isEmpty()) {
                dbSettings.setScriptResourcePaths(SCRIPT_RESOURCE_PATHS);
                //Settings with their own script paths keep their own choice
                dbSettings.setEmptySpaceTemplate(lazyTablesSupported());
            }

            dataSourceProvider = new CachedPooledDataSources(dbSettings);
            retryAttempted = false;
            missingPartitionRecoveryAttempted = false;
            DataSourceProvider.setDefaultProvider(dataSourceProvider);
            this.dbSettings = dbSettings;
        }
    }

    /**
     * Whether this connector supports lazy space tables: it requests the empty-space template from the script check and
     * resolves the lazy levels of its events. Connectors with another table layout do not.
     */
    protected boolean lazyTablesSupported() {
        return true;
    }

    protected <R, T extends com.here.xyz.psql.QueryRunner<?, R>> R run(T runner) throws SQLException, ErrorResponseException {
        return runner.withDataSourceProvider(dataSourceProvider).run();
    }

    protected <R, T extends com.here.xyz.psql.QueryRunner<?, R>> R write(T runner) throws SQLException, ErrorResponseException {
        return runner.withDataSourceProvider(dataSourceProvider).write();
    }

    /**
     * @deprecated No retries are necessary anymore as table creation is not done lazily anymore
     */
    @Deprecated
    private boolean retryCausedOnServerlessDB(Exception e) {
        /** If a timeout comes directly after the invocation it could rely
         * on serverless aurora scaling. Then we should retry again.
         * 57014 - query_canceled
         * 57P01 - admin_shutdown
         * */
        if(e instanceof SQLException
            && ((SQLException)e).getSQLState() != null
            && (
            ((SQLException)e).getSQLState().equalsIgnoreCase("57014") ||
                ((SQLException)e).getSQLState().equalsIgnoreCase("57P01") ||
                ((SQLException)e).getSQLState().equalsIgnoreCase("08003") ||
                ((SQLException)e).getSQLState().equalsIgnoreCase("08006")
        )
        ) {
            int remainingSeconds = FunctionRuntime.getInstance().getRemainingTime() / 1000;

            if(!isRemainingTimeSufficient(remainingSeconds)){
                return false;
            }
            if (!retryAttempted) {
                logger.warn("{} Retryable error detected! RemainingTime: {} ", traceItem, remainingSeconds, e);
                return true;
            }
        }
        return false;
    }

    protected FeatureCollection executeModifyFeatures(ModifyFeaturesEvent event) throws Exception {
        if (ConnectorParameters.fromEvent(event).isReadOnly())
            throw new ErrorResponseException(NOT_IMPLEMENTED, "ModifyFeaturesEvent is not supported by this storage connector.");

        //Update the features to insert
        List<Feature> inserts = Optional.ofNullable(event.getInsertFeatures()).orElse(new ArrayList<>());
        List<Feature> updates = Optional.ofNullable(event.getUpdateFeatures()).orElse(new ArrayList<>());
        List<Feature> upserts = Optional.ofNullable(event.getUpsertFeatures()).orElse(new ArrayList<>());

        //Generate feature ID
        Stream.of(inserts, upserts)
            .flatMap(Collection::stream)
            .filter(feature -> feature.getId() == null)
            .forEach(feature -> feature.setId(Random.randomAlphaNumeric(16)));

        //Call finalize feature
        Stream.of(inserts, updates, upserts)
            .flatMap(Collection::stream)
            .forEach(feature -> Feature.finalizeFeature(feature, event.getSpace()));

        final boolean includeOldStates = event.getParams() != null && event.getParams().get(INCLUDE_OLD_STATES) == Boolean.TRUE;

        final FeatureCollection collection = new FeatureCollection();
        collection.setFeatures(new ArrayList<>());

        Map<String, String> deletes = Optional.ofNullable(event.getDeleteFeatures()).orElse(new HashMap<>());
        List<FeatureCollection.ModificationFailure> fails = Optional.ofNullable(event.getFailed()).orElse(new ArrayList<>());
        //The failures the event came with, see the retry after the recovery of a missing history partition
        final int incomingFailCount = fails.size();

        List<String> originalUpdates = updates.stream().map(Feature::getId).collect(Collectors.toList());
        List<String> originalDeletes = new ArrayList<>(deletes.keySet());
        //Handle deletes / updates on extended spaces
        if (isForExtendingSpace(event) && event.getContext() == DEFAULT) {
            if (!deletes.isEmpty()) {
                //Transform the incoming deletes into upserts with deleted flag for features which exist in the extended layer (base)
                Set<String> existingIdsInBase = loadExistingBaseFeatureIds(event, originalDeletes);

                for (String featureId : originalDeletes) {
                  if (existingIdsInBase.contains(featureId)) {
                      long now = System.currentTimeMillis();
                      Feature toDelete = new Feature()
                        .withId(featureId)
                        .withProperties(new Properties().withXyzNamespace(new XyzNamespace()
                            .withDeleted(true)
                            .withAuthor(event.getAuthor())
                            .withCreatedAt(now)
                            .withUpdatedAt(now)
                        ));

                    try {
                      toDelete.getProperties().getXyzNamespace().setVersion(Long.parseLong(deletes.get(featureId)));
                    }
                    catch (Exception ignore) {}

                    upserts.add(toDelete);
                    deletes.remove(featureId);
                  }
                }
            }

            //TODO: The following is a workaround for a bug in the implementation LFE (in GetFeatures QR) that it filters out operations "H" / "J" which it should not in that case
            if (!inserts.isEmpty() && readVersionsToKeep(event) == 1) {
              //Transform the incoming inserts into upserts. That way on the creation of the query we make sure to always check again whether some object exists already for the ID
              upserts.addAll(inserts);
              inserts.clear();
            }

            if (!updates.isEmpty()) {
                //Transform the incoming updates into upserts, because we don't know whether the object is existing in the extension already
                upserts.addAll(updates);
                updates.clear();
            }
        }

        long version;
        try {
          /** Include Old states */
          if (includeOldStates) {
            List<String> idsToFetch = getAllIds(inserts, updates, upserts, deletes);
            List<Feature> existingFeatures = loadExistingFeatures(event, idsToFetch);
            if (existingFeatures != null) {
              collection.setOldFeatures(existingFeatures);
            }
          }

          /** Include Upserts */
          if (!upserts.isEmpty()) {
            List<String> upsertIds = upserts.stream().map(Feature::getId).filter(Objects::nonNull).collect(Collectors.toList());
            List<String> existingIds = run(new FetchExistingIds(new FetchIdsInput(readTableFromEvent(event),
                upsertIds)));
            upserts.forEach(f -> {
                if (existingIds.contains(f.getId())) {
                    //todo: check intension of setting createdAt to 0
                    //f.getProperties().getXyzNamespace().withCreatedAt(0);
                    updates.add(f);
                }
                else {
                    XyzNamespace xyzNamespace = f.getProperties().getXyzNamespace();
                    //The Hub sends the createdAt of the visible feature, which can come from the base
                    if (readVersionsToKeep(event) <= 1 || xyzNamespace.getCreatedAt() <= 0)
                        xyzNamespace.withCreatedAt(xyzNamespace.getUpdatedAt());
                    inserts.add(f);
                }
            });
          }

          version = run(new GetNextVersion<>(event));
        }
        catch (Exception e) {
          if (!retryAttempted) {
              retryAttempted = true;
              logger.warn("{} triggered retry.", traceItem, e);
              return executeModifyFeatures(event);
          }
          else
              throw e;
        }

        /*
        NOTE: This is a workaround for tables which have no unique constraint
        TODO: Remove this workaround once all constraints have been adjusted accordingly
         */
        boolean uniqueConstraintExists = checkUniqueTableConstraint(event);

        try (final Connection connection = dataSourceProvider.getWriter().getConnection()) {

            boolean previousAutoCommitState = connection.getAutoCommit();
            connection.setAutoCommit(!event.getTransaction());

            try {
                if (deletes.size() > 0) {
                    DatabaseWriter.modifyFeatures(this, event, DELETE, collection, fails, new ArrayList(deletes.entrySet()), connection, version, uniqueConstraintExists);
                }
                if (inserts.size() > 0) {
                    DatabaseWriter.modifyFeatures(this, event, INSERT, collection, fails, inserts, connection, version, uniqueConstraintExists);
                }
                if (updates.size() > 0) {
                    DatabaseWriter.modifyFeatures(this, event, UPDATE, collection, fails, updates, connection, version, uniqueConstraintExists);
                }

                if (event.getTransaction()) {
                    /** Commit SQLS in one transaction */
                    connection.commit();
                }
            } catch (Exception e) {
                /** No time left for processing */
                if(e instanceof SQLException sqlException && sqlException.getSQLState() !=null
                        && sqlException.getSQLState().equalsIgnoreCase("54000")) {
                    throw e;
                }

                //A missing table fails the write without a retry: it answers 404 instead of reporting a write that did not happen
                SQLException missingTable = DatabaseWriter.findUndefinedTable(e);
                if (missingTable != null) {
                    if (event.getTransaction())
                        connection.rollback();
                    throw missingTable;
                }

                //A write that reached the empty-space template indicates a missed materialization, it must never succeed
                if (LazySpaceTables.isTemplateWriteError(e)) {
                    if (event.getTransaction())
                        connection.rollback();
                    throw new ErrorResponseException(EXCEPTION, LazySpaceTables.TEMPLATE_WRITE_MESSAGE, e);
                }

                /** Add objects which are responsible for the failed operation */
                event.setFailed(fails);

                if (canRecoverHistoryPartition() && DatabaseWriter.isMissingHistoryPartitionException(e)) {
                    recoverHistoryPartition(event, version, connection);
                    //The retry writes all features again, so it must only see the failures the event came with
                    fails.subList(incomingFailCount, fails.size()).clear();
                    if (!connection.isClosed()) {
                        connection.setAutoCommit(previousAutoCommitState);
                        //Release the connection before the retry, Lambda connectors have a pool size of 1
                        connection.close();
                    }
                    retryAttempted = true;
                    logger.warn("{} Retrying the write after the recovery of a missing history partition.", traceItem);
                    return executeModifyFeatures(event);
                }

                if (retryCausedOnServerlessDB(e) && !retryAttempted) {
                    if(!connection.isClosed())
                    { connection.setAutoCommit(previousAutoCommitState);
                      connection.close();
                    }
                    retryAttempted = true;
                    logger.warn("{} triggered retry.", traceItem, e);
                    return executeModifyFeatures(event);
                }

                if (event.getTransaction()) {
                    connection.rollback();

                    logger.warn("{} Transaction has failed. ", traceItem, e);
                    connection.close();

                    Map<String, Object> errorDetails = new HashMap<>();

                    if (e instanceof BatchUpdateException || fails.size() >= 1) {
                        //23505 = Object already exists
                        if (e instanceof BatchUpdateException bue && !bue.getSQLState().equalsIgnoreCase("23505"))
                            throw e;

                        errorDetails.put("FailedList", fails);
                        throw new ErrorResponseException(new ErrorResponse().withErrorDetails(errorDetails).withError(XyzError.CONFLICT)
                            .withErrorMessage(DatabaseWriter.TRANSACTION_ERROR_GENERAL));
                    }
                    else {
                        errorDetails.put(DatabaseWriter.TRANSACTION_ERROR_GENERAL,
                                (e instanceof SQLException sqlException && sqlException.getSQLState() != null)
                                        ? "SQL-state: " + sqlException.getSQLState() : "Unexpected Error occurred");
                        throw new ErrorResponseException(new ErrorResponse().withErrorDetails(errorDetails).withError(XyzError.BAD_GATEWAY)
                            .withErrorMessage(DatabaseWriter.TRANSACTION_ERROR_GENERAL));
                    }
                }

                if (!retryAttempted) {
                    if(!connection.isClosed()) {
                        connection.setAutoCommit(previousAutoCommitState);
                        connection.close();
                    }
                    //Retry
                    retryAttempted = true;
                    logger.warn("{} triggered retry.", traceItem, e);
                    return executeModifyFeatures(event);
                }
            }
            finally
            {
                if(!connection.isClosed()) {
                    connection.setAutoCommit(previousAutoCommitState);
                    connection.close();
                }
            }

            /** filter out failed ids */
            final List<String> failedIds = fails.stream().map(FeatureCollection.ModificationFailure::getId)
                .filter(Objects::nonNull).collect(Collectors.toList());
            final List<String> insertIds = inserts.stream().map(Feature::getId)
                .filter(x -> !failedIds.contains(x) && !originalUpdates.contains(x) && !originalDeletes.contains(x)).collect(Collectors.toList());
            final List<String> updateIds = originalUpdates.stream()
                .filter(x -> !failedIds.contains(x) && !originalDeletes.contains(x)).collect(Collectors.toList());
            final List<String> deleteIds = originalDeletes.stream()
                .filter(x -> !failedIds.contains(x)).collect(Collectors.toList());

            collection.setFailed(fails);

            if (insertIds.size() > 0) {
                if (collection.getInserted() == null) {
                    collection.setInserted(new ArrayList<>());
                }

                collection.getInserted().addAll(insertIds);
            }

            if (updateIds.size() > 0) {
                if (collection.getUpdated() == null) {
                    collection.setUpdated(new ArrayList<>());
                }
                collection.getUpdated().addAll(updateIds);
            }

            if (deleteIds.size() > 0) {
                if (collection.getDeleted() == null) {
                    collection.setDeleted(new ArrayList<>());
                }
                collection.getDeleted().addAll(deleteIds);
            }

            //Set the version in the elements being returned
            collection.getFeatures().forEach(f -> f.getProperties().getXyzNamespace().setVersion(version));

            return collection;
        }
    }

    /**
     * Whether a write that fails on a missing history partition is still aborted, so that this handler creates the partition and
     * retries the write. That happens at most once per invocation, afterwards the error fails the write like any other one.
     */
    boolean canRecoverHistoryPartition() {
        return !missingPartitionRecoveryAttempted;
    }

    /**
     * Creates the history partition that the write at the specified version is missing, before the caller retries the write once.
     * Errors of the creation are logged, not thrown. The retry then fails like any other write, unless another writer has created
     * the partition in the meantime. Only a lack of remaining time is thrown (54000), like everywhere else in the write.
     */
    private void recoverHistoryPartition(ModifyFeaturesEvent event, long version, Connection connection) throws SQLException {
        missingPartitionRecoveryAttempted = true;

        int remainingSeconds = FunctionRuntime.getInstance().getRemainingTime() / 1000;
        if (!isRemainingTimeSufficient(remainingSeconds))
            throw new SQLException("No time left to create the missing history partition.", "54000");

        String schema = dbSettings.getSchema();
        String table = readTableFromEvent(event);
        long partitionNo = Math.floorDiv(version, PARTITION_SIZE);
        //Do not log the write's exception, the one of a batch contains the statement with all its parameters
        logger.warn("{} History partition {} of {}.{} is missing for version {}. Creating it before the retry.",
            traceItem, partitionNo, schema, table, version);

        boolean previousAutoCommitState = connection.getAutoCommit();
        try {
            if (!previousAutoCommitState)
                connection.rollback();
            connection.setAutoCommit(true);
            advisoryLock(table, connection);
            try (Statement statement = connection.createStatement()) {
                statement.setQueryTimeout(calculateTimeout());
                statement.execute(XyzSpaceTableHelper.buildCreateHistoryPartitionQuery(schema, table, partitionNo, true)
                    .toExecutableQueryString());
            }
            finally {
                advisoryUnlock(table, connection);
            }
        }
        catch (SQLException ce) {
            if (NO_TIME_LEFT_SQL_STATE.equals(ce.getSQLState()))
                throw ce;
            if (DUPLICATE_TABLE_SQL_STATE.equals(ce.getSQLState()))
                logger.info("{} History partition {} of {}.{} was created concurrently.", traceItem, partitionNo, schema, table);
            else
                logger.warn("{} Failed to create history partition {} of {}.{}, SQL-state: {}. Retrying the write anyway.",
                    traceItem, partitionNo, schema, table, ce.getSQLState(), ce);
        }
        finally {
            connection.setAutoCommit(previousAutoCommitState);
        }
    }

    /**
     * Whether the target table carries its "_unique" constraint, which decides the shape of the
     * upsert statement. Cached with a short expiry: it only changes when a table is created or
     * migrated, but was looked up on every write request.
     *
     * Keyed by the cache key of the database settings rather than by their ID, so that a connector
     * repointed at another database or schema does not read the answer for the previous one.
     */
    private static final Map<String, Boolean> UNIQUE_CONSTRAINT_CACHE = ExpiringMap.builder()
        .maxSize(1024)
        .expirationPolicy(ExpirationPolicy.CREATED)
        .expiration(1, TimeUnit.MINUTES)
        .build();

    private boolean checkUniqueTableConstraint(ModifyFeaturesEvent event) throws SQLException {
        String table = readTableFromEvent(event);
        String cacheKey = getDatabaseSettings().getCacheKey() + "/" + table;

        Boolean cached = UNIQUE_CONSTRAINT_CACHE.get(cacheKey);
        if (cached != null)
            return cached;

        boolean exists = new SQLQuery("SELECT 1 FROM pg_catalog.pg_constraint "
            + "WHERE connamespace::regnamespace::text = #{schema} AND conname = #{constraintName}")
            .withNamedParameter("schema", getDatabaseSettings().getSchema())
            .withNamedParameter("constraintName", table + "_unique")
            .run(dataSourceProvider, rs -> rs.next());

        UNIQUE_CONSTRAINT_CACHE.put(cacheKey, exists);
        return exists;
    }

    /**
     * Removes the cached answer of {@link #checkUniqueTableConstraint(ModifyFeaturesEvent)} for a table, e.g. the one of the
     * SnapStart priming.
     *
     * @return Whether an answer was cached
     */
    static boolean forgetUniqueTableConstraint(DatabaseSettings dbSettings, String table) {
        return UNIQUE_CONSTRAINT_CACHE.remove(dbSettings.getCacheKey() + "/" + table) != null;
    }

    private List<Feature> loadExistingFeatures(ModifyFeaturesEvent event, List<String> idsToFetch) throws SQLException,
        ErrorResponseException {
        GetFeaturesByIdEvent fetchEvent = new GetFeaturesByIdEvent()
            .withSpace(event.getSpace())
            .withContext(event.getContext())
            .withStreamId(event.getStreamId())
            .withParams(event.getParams())
            .withConnectorParams(event.getConnectorParams())
            .withIds(idsToFetch);

      try {
        return run(new GetFeaturesById(fetchEvent)).getFeatures();
      }
      catch (JsonProcessingException e) {
        logger.error("Error while fetching existing features during feature modification.", e);
        return Collections.emptyList();
      }
    }

    /**
     * Loads IDs visible in the immediate effective base, honoring nested composition and configured base versions.
     */
    private Set<String> loadExistingBaseFeatureIds(ModifyFeaturesEvent event, List<String> idsToFetch)
        throws SQLException, ErrorResponseException {
      Map<String, Object> extension = (Map<String, Object>) event.getParams().get("extends");
      Object nestedExtension = extension.get("extends");

      Map<String, Object> baseParams = new HashMap<>();
      // The base's table name is not necessarily the same as the extension's table name, so we need to pass it explicitly to the base query.
      if (extension.get(TABLE_NAME) != null)
        baseParams.put(TABLE_NAME, extension.get(TABLE_NAME));
      if (nestedExtension != null)
        baseParams.put("extends", nestedExtension);

      Ref baseRef = getBaseVersion(event)
          .map(Ref::new)
          .orElse(new Ref(HEAD));

      GetFeaturesByIdEvent fetchEvent = new GetFeaturesByIdEvent()
          .withSpace((String) extension.get("spaceId"))
          .withContext(DEFAULT)
          .withRef(baseRef)
          .withStreamId(event.getStreamId())
          .withParams(baseParams)
          .withConnectorParams(event.getConnectorParams())
          .withIds(idsToFetch)
          //The base's own retention is unknown here; this lookup just needs the history-enabled read shape
          .withVersionsToKeep(Integer.MAX_VALUE);

      GetFeatureIds baseIdsQuery = new GetFeatureIds(fetchEvent);
      baseIdsQuery.setUseReadReplica(false);
      baseIdsQuery.setMinVersionCheckEnabled(false);
      return run(baseIdsQuery).getIds();
    }

    private List<String> getAllIds(List<Feature> inserts, List<Feature> updates, List<Feature> upserts, Map<String, ?> deletes) {
      List<String> ids = Stream.concat(
              Stream
                  .of(inserts, updates, upserts)
                  .flatMap(Collection::stream)
                  .map(Feature::getId),
              deletes.keySet().stream()
          )
          .filter(Objects::nonNull)
          .collect(Collectors.toList());

      return ids;
    }

    private static boolean isForExtendingSpace(Event event) {
        return event.getParams() != null && event.getParams().containsKey("extends");
    }

    public static int readVersionsToKeep(Event event) {
        if (event.getParams() == null || !event.getParams().containsKey("versionsToKeep"))
            return DEFAULT_VERSIONS_TO_KEEP;
        return (int) event.getParams().get("versionsToKeep");
    }

    static int calculateTimeout() throws SQLException{
        int remainingSeconds = FunctionRuntime.getInstance().getRemainingTime() / 1000;

        if (!isRemainingTimeSufficient(remainingSeconds))
            throw new SQLException("No time left to execute query.","54000");

        int timeout = remainingSeconds - 2;
        logger.debug("{} New timeout for query set to '{}'", FunctionRuntime.getInstance().getStreamId(), timeout);
        return timeout;
    }

    private static boolean isRemainingTimeSufficient(int remainingSeconds) {
        if (remainingSeconds <= MIN_REMAINING_TIME_FOR_RETRY_SECONDS) {
            logger.warn("{} Not enough time left to execute query: {}s", FunctionRuntime.getInstance().getStreamId(), remainingSeconds);
            return false;
        }
        return true;
    }

    public DatabaseSettings getDatabaseSettings() {
        return dbSettings;
    }
}
