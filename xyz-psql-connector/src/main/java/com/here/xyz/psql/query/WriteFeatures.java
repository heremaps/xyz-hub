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

import static com.here.xyz.responses.XyzError.CONFLICT;
import static com.here.xyz.responses.XyzError.EXCEPTION;
import static com.here.xyz.responses.XyzError.NOT_FOUND;
import static com.here.xyz.util.db.pg.SQLError.FEATURE_EXISTS;
import static com.here.xyz.util.db.pg.SQLError.FEATURE_NOT_EXISTS;
import static com.here.xyz.util.db.pg.SQLError.RETRYABLE_VERSION_CONFLICT;
import static com.here.xyz.util.db.pg.XyzSpaceTableHelper.PARTITION_SIZE;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.here.xyz.XyzSerializable;
import com.here.xyz.connectors.ErrorResponseException;
import com.here.xyz.events.ContextAwareEvent.SpaceContext;
import com.here.xyz.events.WriteFeaturesEvent;
import com.here.xyz.models.geojson.implementation.FeatureCollection;
import com.here.xyz.psql.QueryRunner;
import com.here.xyz.responses.XyzError;
import com.here.xyz.util.NodeExecutableLocator;
import com.here.xyz.util.db.SQLQuery;
import com.here.xyz.util.db.datasource.DataSourceProvider;
import com.here.xyz.util.db.pg.FeatureWriterQueryBuilder.FeatureWriterQueryContextBuilder;
import com.here.xyz.util.db.pg.LazySpaceTables;
import com.here.xyz.util.db.pg.SQLError;
import com.here.xyz.util.runtime.FunctionRuntime;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class WriteFeatures extends ExtendedSpace<WriteFeaturesEvent, FeatureCollection> {
  private static final Logger logger = LogManager.getLogger(WriteFeatures.class);
  boolean responseDataExpected;
  boolean debug = "true".equalsIgnoreCase(System.getenv().get("DEBUG_FW"));

  public WriteFeatures(WriteFeaturesEvent event) throws SQLException, ErrorResponseException {
    super(event);
    responseDataExpected = event.isResponseDataExpected();
  }

  @Override
  protected SQLQuery buildQuery(WriteFeaturesEvent event) throws ErrorResponseException {
    List<String> tables = new ArrayList<>();
    List<Long> tableBoundVersions = null;
    SpaceContext spaceContext = null;
    String rootTableName = getDefaultTable(event);

    if (isExtendedSpace(event)) {
      tables.add(getExtendedTable(event));
      if (is2LevelExtendedSpace(event))
        tables.add(getIntermediateTable(event));
      spaceContext = event.getContext();
    }
    tables.add(rootTableName);

    if (hasBoundBaseVersion(event)) {
      /*
      With context = SUPER the write target becomes the immediate base (see FeatureWriter._targetTable), which is exactly the
      table the extension binds to a fixed version. FeatureApi rejects all SUPER modifications already, so this only guards
      callers which bypass the hub.
       */
      if (spaceContext == SpaceContext.SUPER && getBaseVersion(event).isPresent())
        throw new ErrorResponseException(XyzError.ILLEGAL_ARGUMENT, "Writing with context " + SpaceContext.SUPER
            + " is not supported for a composite space which is bound to a specific version of its base space.");

      tableBoundVersions = buildTableBoundVersions(event);
    }

    FeatureWriterQueryContextBuilder queryContextBuilder = new FeatureWriterQueryContextBuilder()
        .withSchema(getSchema())
        .withTables(tables)
        .withTableBoundVersions(tableBoundVersions)
        .withSpaceContext(spaceContext)
        .withHistoryEnabled(event.getVersionsToKeep() > 1)
        .withBatchMode(true)
        .with("tableLayout",getTableLayout())
        .with("debug", "true".equals(System.getenv("FW_DEBUG")))
        .with("queryId", FunctionRuntime.getInstance().getStreamId())
        .with("PARTITION_SIZE", PARTITION_SIZE)
        .with("minVersion", event.getMinVersion())
        .with("versionsToKeep", event.getVersionsToKeep())
        .with("pw", getDataSourceProvider().getDatabaseSettings().getPassword())
        .with("skipNonModified", true);

    if (event.getRef() != null && event.getRef().isSingleVersion() && !event.getRef().isHead())
      queryContextBuilder.withBaseVersion(event.getRef().getVersion());

    return new SQLQuery("SELECT write_features(#{modifications}, 'Modifications', #{author}, #{responseDataExpected});")
        .withLoggingEnabled(false)
        .withContext(queryContextBuilder.build())
        .withNamedParameter("modifications", XyzSerializable.serialize(event.getModifications()))
        .withNamedParameter("author", event.getAuthor())
        .withNamedParameter("responseDataExpected", event.isResponseDataExpected())
        .withRetryableErrorCodes(Set.of(RETRYABLE_VERSION_CONFLICT.errorCode));
  }

  /**
   * Returns the bound version of each table, positionally aligned with the tables of the composite. The write target is never bound.
   * In a two-level composite the outer extension's version binds the intermediate table, while the intermediate extension's version
   * binds the root table.
   */
  private List<Long> buildTableBoundVersions(WriteFeaturesEvent event) {
    List<Long> tableBoundVersions = new ArrayList<>();
    if (is2LevelExtendedSpace(event))
      tableBoundVersions.add(getIntermediateBaseVersion(event).orElse(null));
    tableBoundVersions.add(getBaseVersion(event).orElse(null));
    tableBoundVersions.add(null); //The write target itself is never bound
    return tableBoundVersions;
  }

  @Override
  protected FeatureCollection run(DataSourceProvider dataSourceProvider) throws ErrorResponseException {
    if (debug)
      return runWithDebugging(dataSourceProvider);
    try {
      return super.run(dataSourceProvider);
    }
    catch (SQLException e) {
      final String message = e.getMessage();
      String cleanMessage = message.contains("\n") ? message.substring(0, message.indexOf("\n")) : message;
      SQLError sqlError = SQLError.fromErrorCode(e.getSQLState());
      String details = message.contains("\n") && sqlError != FEATURE_EXISTS && sqlError != FEATURE_NOT_EXISTS
          ? message.substring(message.indexOf("\n") + 1)
          : null;
      throw switch (sqlError) {
        case VERSION_CONFLICT_ERROR -> {
          String[] detailLines = details.split("\n");
          yield new ErrorResponseException(CONFLICT, cleanMessage, e)
            .withInternalDetails(details)
            .withErrorResponseDetails(Map.of("hint", detailLines[1].trim()));
        }
        case FEATURE_EXISTS, MERGE_CONFLICT_ERROR, RETRYABLE_VERSION_CONFLICT -> new ErrorResponseException(CONFLICT, cleanMessage, e).withInternalDetails(details);
        case DUPLICATE_KEY -> new ErrorResponseException(CONFLICT, "Conflict while writing features.", e).withInternalDetails(details); //TODO: Handle all conflicts in FeatureWriter properly
        case FEATURE_NOT_EXISTS -> new ErrorResponseException(NOT_FOUND, cleanMessage, e).withInternalDetails(details);
        case ILLEGAL_ARGUMENT -> new ErrorResponseException(XyzError.ILLEGAL_ARGUMENT, cleanMessage, e).withInternalDetails(details);
        case EMPTY_TEMPLATE_WRITE -> new ErrorResponseException(EXCEPTION, LazySpaceTables.TEMPLATE_WRITE_MESSAGE, e)
            .withInternalDetails(details);
        //The feature writer takes a version first, so a write to the template fails on its exhausted sequence (2200H)
        //IMPORT_TARGET_NOT_EMPTY and DUPLICATE_IDS_AFTER_LOAD are raised by the import into an empty layer only, never by a write
        //of features
        case XYZ_EXCEPTION, IMPORT_TARGET_NOT_EMPTY, DUPLICATE_IDS_AFTER_LOAD, UNKNOWN -> new ErrorResponseException(EXCEPTION,
            LazySpaceTables.isTemplateWriteError(e) ? LazySpaceTables.TEMPLATE_WRITE_MESSAGE : e.getMessage(), e)
            .withInternalDetails(details);
      };
    }
  }

  private FeatureCollection runWithDebugging(DataSourceProvider dataSourceProvider) {
    final String START_MARKER = "###RESULT-START###";
    final String END_MARKER = "###RESULT-END###";
    try {
      Method prepareQueryMethod = QueryRunner.class.getDeclaredMethod("prepareQuery");
      prepareQueryMethod.setAccessible(true);
      SQLQuery preparedQuery = (SQLQuery) prepareQueryMethod.invoke(this);

      String queryJson = preparedQuery.toString();

      ProcessBuilder pb = new ProcessBuilder(
          NodeExecutableLocator.findNode(),
          "--inspect-brk=9229",
          "xyz-util/src/test/js/db/featurewriter/TestFeatureWriter.js",
          dataSourceProvider.getDatabaseSettings().getJdbcUrl(false)
      );

      Process process = pb.start();

      //Pipe the (potentially very large) queryJson into the process' stdin instead of passing it as a command line argument.
      Thread stdinWriter = new Thread(() -> {
        try (OutputStream os = process.getOutputStream()) {
          os.write(queryJson.getBytes());
          os.flush();
        }
        catch (IOException e) {
          throw new RuntimeException("Error writing queryJson to process stdin.", e);
        }
      });
      stdinWriter.start();

      try (InputStream is = process.getInputStream()) {
        String stdout;
        stdout = new String(is.readAllBytes());
        int startIndex = stdout.indexOf(START_MARKER);
        int endIndex = stdout.indexOf(END_MARKER);
        String result = stdout.substring(startIndex + START_MARKER.length(), endIndex).trim();
        //TODO: Parse errors into SQLErrors correctly
        return XyzSerializable.deserialize(result);
      }
    }
    catch (NoSuchMethodException | IllegalAccessException | InvocationTargetException | InterruptedException | IOException e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  public FeatureCollection handle(ResultSet rs) throws SQLException {
    try {
      return responseDataExpected && rs.next()
          ? XyzSerializable.deserialize(rs.getString(1), FeatureCollection.class)
          : new FeatureCollection();
    }
    catch (JsonProcessingException e) {
      throw new RuntimeException("Error parsing query result.", e);
    }
  }
}
