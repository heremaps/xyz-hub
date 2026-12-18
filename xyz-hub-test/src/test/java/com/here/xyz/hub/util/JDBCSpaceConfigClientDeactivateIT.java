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

package com.here.xyz.hub.util;

import static org.assertj.core.api.Assertions.assertThat;

import com.here.xyz.hub.Config;
import com.here.xyz.hub.Service;
import com.here.xyz.hub.config.jdbc.JDBCSpaceConfigClient;
import com.here.xyz.hub.connectors.models.Space;
import com.here.xyz.models.hub.Space.ConnectorRef;
import com.here.xyz.models.hub.Space.Extension;
import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.logging.log4j.Marker;
import org.apache.logging.log4j.MarkerManager;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * DS-2872: the deactivation of an extension on the JDBC space store. It changes only {@code active} and never re-creates a space
 * that was deleted in parallel to the deletion of its base.
 */
class JDBCSpaceConfigClientDeactivateIT {

  private static final Marker MARKER = MarkerManager.getMarker(JDBCSpaceConfigClientDeactivateIT.class.getSimpleName());
  private static final String DB_URL = System.getenv().getOrDefault("STORAGE_DB_URL", "jdbc:postgresql://localhost/postgres");
  private static final String DB_USER = System.getenv().getOrDefault("STORAGE_DB_USER", "postgres");
  private static final String DB_PASSWORD = System.getenv().getOrDefault("STORAGE_DB_PASSWORD", "password");
  private static final String ID_PREFIX = JDBCSpaceConfigClientDeactivateIT.class.getSimpleName() + "_"
      + RandomStringUtils.randomAlphanumeric(5);

  private static CountingClient spaces;

  @BeforeAll
  static void setUp() {
    //The client reads the database settings from the service configuration when it is created
    Config previousConfiguration = Service.configuration;
    try {
      Service.configuration = new Config();
      Service.configuration.STORAGE_DB_URL = DB_URL;
      Service.configuration.STORAGE_DB_USER = DB_USER;
      Service.configuration.STORAGE_DB_PASSWORD = DB_PASSWORD;
      spaces = new CountingClient();
    }
    finally {
      Service.configuration = previousConfiguration;
    }
    awaitResult(spaces.init());
  }

  @AfterAll
  static void deleteSpaces() throws SQLException {
    try (Connection connection = connection();
        PreparedStatement delete = connection.prepareStatement("DELETE FROM xyz_config.xyz_space WHERE id LIKE ?")) {
      delete.setString(1, ID_PREFIX + "%");
      delete.executeUpdate();
    }
  }

  @BeforeEach
  void clearInvalidations() {
    spaces.invalidations.clear();
  }

  @Test
  void deactivateSetsOnlyActive() throws SQLException {
    Space extension = extension("ext");
    awaitResult(spaces.store(MARKER, extension));
    spaces.invalidations.clear();
    Map<String, Object> expected = config(extension.getId());
    assertThat(expected).doesNotContainKey("active");
    expected.put("active", false);

    assertThat(awaitResult(spaces.deactivate(MARKER, extension.getId()))).isTrue();

    assertThat(config(extension.getId())).isEqualTo(expected);
    assertThat(spaces.invalidations).containsExactly(extension.getId());
    Space loaded = awaitResult(spaces.get(MARKER, extension.getId()));
    assertThat(loaded.isActive()).isFalse();
    assertThat(loaded.getExtension().getSpaceId()).isEqualTo(extension.getExtension().getSpaceId());
  }

  @Test
  void deactivateDoesNotRecreateADeletedSpace() throws SQLException {
    Space extension = extension("ext-deleted");
    awaitResult(spaces.store(MARKER, extension));
    //The lookup of the extending spaces happens before the parallel deletion
    assertThat(awaitResult(spaces.getSpacesFromSuper(MARKER, extension.getExtension().getSpaceId())))
        .extracting(Space::getId).containsExactly(extension.getId());
    awaitResult(spaces.delete(MARKER, extension.getId()));
    spaces.invalidations.clear();

    assertThat(awaitResult(spaces.deactivate(MARKER, extension.getId()))).isFalse();

    assertThat(config(extension.getId())).isNull();
    assertThat(spaces.invalidations).isEmpty();
  }

  @Test
  void deactivateOfAnUnknownSpaceCreatesNothing() throws SQLException {
    String unknownId = ID_PREFIX + "-unknown";

    assertThat(awaitResult(spaces.deactivate(MARKER, unknownId))).isFalse();

    assertThat(config(unknownId)).isNull();
  }

  private static Space extension(String suffix) {
    String spaceId = ID_PREFIX + "-" + suffix;
    Space space = new Space();
    space.setId(spaceId);
    space.setOwner("deactivate-owner");
    space.setTitle("title of " + spaceId);
    space.setStorage(new ConnectorRef().withId("psql").withParams(Map.of("other", "kept")));
    //A base of its own per space, so that the lookup by base only finds the space of the test
    space.setExtension(new Extension().withSpaceId(spaceId + "-base"));
    return space;
  }

  /**
   * @return The stored configuration of the space as plain values, or null if there is no row for it
   */
  private static Map<String, Object> config(String spaceId) throws SQLException {
    try (Connection connection = connection();
        PreparedStatement select = connection.prepareStatement("SELECT config::text FROM xyz_config.xyz_space WHERE id = ?")) {
      select.setString(1, spaceId);
      try (ResultSet rs = select.executeQuery()) {
        return rs.next() ? new JsonObject(rs.getString(1)).getMap() : null;
      }
    }
  }

  private static Connection connection() throws SQLException {
    return DriverManager.getConnection(DB_URL, DB_USER, DB_PASSWORD);
  }

  private static <T> T awaitResult(Future<T> future) {
    return future.toCompletionStage().toCompletableFuture().join();
  }

  /**
   * Counts cache invalidations instead of broadcasting them.
   */
  private static class CountingClient extends JDBCSpaceConfigClient {
    final List<String> invalidations = new ArrayList<>();

    @Override
    public void invalidateCache(String spaceId) {
      invalidations.add(spaceId);
      cache.remove(spaceId);
    }
  }
}
