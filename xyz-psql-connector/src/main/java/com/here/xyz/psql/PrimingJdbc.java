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

import static java.nio.charset.StandardCharsets.UTF_8;

import com.here.xyz.util.db.datasource.DataSourceProvider;
import com.here.xyz.util.db.datasource.DatabaseSettings;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Array;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.Set;
import javax.sql.DataSource;
import org.postgresql.core.Parser;

/**
 * The database of the SnapStart priming of the PSQL connector ({@link PsqlPriming}): JDBC objects in the JVM which execute nothing
 * and open no connection.
 * <p>
 * A statement answers one result set for each SQL statement of its text, as pgjdbc does; it splits the text with pgjdbc's parser,
 * like pgjdbc's {@code prepareStatement}. Each result set has one row with the columns that the queries of the connector read
 * ({@link #value(String)}). Updates and the statements of a batch count one row each. A statement on the table {@link #MISSING_TABLE}
 * fails like one on a table that does not exist (42P01). The SQL texts are recorded.
 */
final class PrimingJdbc {
  /**
   * The table of the error path: statements on it fail with 42P01 (undefined_table)
   */
  static final String MISSING_TABLE = "snapstart-priming-missing";
  static final String FEATURE_ID = "snapstart-priming-1";
  private static final String FEATURE_JSON = "{\"type\":\"Feature\",\"id\":\"" + FEATURE_ID + "\",\"properties\":{\"name\":\"priming\","
      + "\"@ns:com:here:xyz\":{\"createdAt\":1,\"updatedAt\":1,\"version\":1}}}";
  private static final String GEOMETRY_JSON = "{\"type\":\"Point\",\"coordinates\":[8.5,47.3]}";
  private static final byte[] MVT = "priming-mvt".getBytes(UTF_8);
  private static final int MAX_RECORDED_SQL = 200;

  private final DatabaseSettings settings;
  private final DataSourceProvider provider;
  private final Set<String> sql = Collections.synchronizedSet(new LinkedHashSet<>());

  PrimingJdbc(DatabaseSettings settings) {
    this.settings = settings;
    DataSource dataSource = proxy(DataSource.class, (proxy, method, args) -> switch (method.getName()) {
      case "getConnection" -> connection();
      default -> defaultAnswer(proxy, method, args);
    });
    //The settings have no script resource paths, so initializing the provider checks no scripts
    provider = new DataSourceProvider(settings) {
      @Override
      public DataSource getReader() {
        return dataSource;
      }

      @Override
      public DataSource getWriter() {
        return dataSource;
      }

      @Override
      public void close() {}
    };
  }

  DatabaseSettings settings() {
    return settings;
  }

  DataSourceProvider provider() {
    return provider;
  }

  /**
   * @return The SQL texts which the statements received, at most {@value #MAX_RECORDED_SQL}
   */
  Set<String> sql() {
    synchronized (sql) {
      return Set.copyOf(sql);
    }
  }

  private Connection connection() {
    boolean[] state = {true, false}; //autoCommit, closed
    return proxy(Connection.class, (proxy, method, args) -> switch (method.getName()) {
      case "prepareStatement" -> statement(PreparedStatement.class, (Connection) proxy, (String) args[0]);
      //DbUtils runs queries with prepareCall
      case "prepareCall" -> statement(CallableStatement.class, (Connection) proxy, (String) args[0]);
      case "createStatement" -> statement(Statement.class, (Connection) proxy, null);
      case "getAutoCommit" -> state[0];
      case "setAutoCommit" -> {
        state[0] = (Boolean) args[0];
        yield null;
      }
      case "isClosed" -> state[1];
      case "close" -> {
        state[1] = true;
        yield null;
      }
      case "isValid" -> true;
      case "createArrayOf" -> proxy(Array.class, PrimingJdbc::defaultAnswer);
      case "getMetaData" -> proxy(DatabaseMetaData.class, PrimingJdbc::defaultAnswer);
      default -> defaultAnswer(proxy, method, args);
    });
  }

  private <T extends Statement> T statement(Class<T> type, Connection connection, String preparedSql) {
    Deque<ResultSet> results = new ArrayDeque<>();
    int[] batch = {0};
    return proxy(type, (proxy, method, args) -> switch (method.getName()) {
      case "execute" -> {
        execute(preparedSql, args, results);
        yield true;
      }
      case "executeQuery" -> {
        execute(preparedSql, args, results);
        yield results.poll();
      }
      case "executeUpdate" -> {
        execute(preparedSql, args, results);
        results.clear();
        yield 1;
      }
      case "executeLargeUpdate" -> {
        execute(preparedSql, args, results);
        results.clear();
        yield 1L;
      }
      case "addBatch" -> {
        if (args != null && args.length == 1)
          record((String) args[0]);
        batch[0]++;
        yield null;
      }
      case "executeBatch" -> {
        checkTable(preparedSql);
        int[] counts = new int[batch[0]];
        Arrays.fill(counts, 1);
        batch[0] = 0;
        yield counts;
      }
      case "getResultSet" -> results.poll();
      case "getMoreResults" -> !results.isEmpty();
      case "getUpdateCount" -> -1;
      //A JDBC driver without parameter metadata, which needs no round trip; DbUtils then sets the parameters without it
      case "getParameterMetaData" -> throw new SQLFeatureNotSupportedException("No parameter metadata in the SnapStart priming");
      case "getGeneratedKeys" -> resultSet(0);
      case "getConnection" -> connection;
      default -> defaultAnswer(proxy, method, args);
    });
  }

  private void execute(String preparedSql, Object[] args, Deque<ResultSet> results) throws SQLException {
    String text = args != null && args.length > 0 && args[0] instanceof String s ? s : preparedSql;
    checkTable(text);
    record(text);
    results.clear();
    int statements = Parser.parseJdbcSql(text, true, preparedSql != null, true, false, false).size();
    for (int i = 0; i < Math.max(1, statements); i++)
      results.add(resultSet(1));
  }

  private static void checkTable(String text) throws SQLException {
    if (text != null && text.contains(MISSING_TABLE))
      throw new SQLException("ERROR: relation \"" + MISSING_TABLE + "\" does not exist", "42P01");
  }

  private void record(String text) {
    synchronized (sql) {
      if (text != null && sql.size() < MAX_RECORDED_SQL)
        sql.add(text);
    }
  }

  private static ResultSet resultSet(int rows) {
    int[] remaining = {rows};
    boolean[] closed = {false};
    return proxy(ResultSet.class, (proxy, method, args) -> switch (method.getName()) {
      case "next" -> remaining[0]-- > 0;
      case "getString", "getObject", "getNString" -> args[0] instanceof String column ? value(column) : null;
      case "getLong" -> args[0] instanceof String column ? number(column) : 1L;
      case "getInt" -> args[0] instanceof String column ? (int) number(column) : 1;
      case "getBytes" -> "bin".equals(args[0]) ? MVT.clone() : null;
      case "wasNull" -> false;
      case "findColumn" -> 1;
      case "getMetaData" -> proxy(ResultSetMetaData.class, PrimingJdbc::defaultAnswer);
      case "isClosed" -> closed[0];
      case "close" -> {
        closed[0] = true;
        yield null;
      }
      default -> defaultAnswer(proxy, method, args);
    });
  }

  /**
   * @return The value of a column of the row of the priming, as the queries of the connector read it
   */
  private static String value(String column) {
    return switch (column) {
      case "jsondata" -> FEATURE_JSON;
      case "geo" -> GEOMETRY_JSON;
      case "id" -> FEATURE_ID;
      case "author" -> "snapstart-priming";
      case "i" -> "1";
      default -> null;
    };
  }

  private static long number(String column) {
    return switch (column) {
      case "version", "min" -> 1L;
      default -> 0L;
    };
  }

  private static Object defaultAnswer(Object proxy, Method method, Object[] args) {
    switch (method.getName()) {
      case "toString":
        return "PrimingJdbc." + proxy.getClass().getInterfaces()[0].getSimpleName();
      case "hashCode":
        return System.identityHashCode(proxy);
      case "equals":
        return proxy == args[0];
      case "isWrapperFor":
        return false;
    }
    Class<?> type = method.getReturnType();
    if (!type.isPrimitive())
      return null;
    if (type == boolean.class)
      return false;
    if (type == long.class)
      return 0L;
    if (type == int.class)
      return 0;
    if (type == short.class)
      return (short) 0;
    if (type == byte.class)
      return (byte) 0;
    if (type == double.class)
      return 0d;
    if (type == float.class)
      return 0f;
    if (type == char.class)
      return (char) 0;
    return null;
  }

  @FunctionalInterface
  private interface Answer {
    Object answer(Object proxy, Method method, Object[] args) throws Exception;
  }

  @SuppressWarnings("unchecked")
  private static <T> T proxy(Class<T> type, Answer answer) {
    InvocationHandler handler = (proxy, method, args) -> {
      try {
        return answer.answer(proxy, method, args);
      }
      catch (InvocationTargetException e) {
        throw e.getCause();
      }
    };
    return (T) Proxy.newProxyInstance(PrimingJdbc.class.getClassLoader(), new Class<?>[]{type}, handler);
  }
}
