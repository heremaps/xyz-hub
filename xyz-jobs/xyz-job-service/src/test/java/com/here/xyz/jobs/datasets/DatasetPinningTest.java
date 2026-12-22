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

package com.here.xyz.jobs.datasets;

import static com.here.xyz.events.ContextAwareEvent.SpaceContext.DEFAULT;
import static com.here.xyz.events.ContextAwareEvent.SpaceContext.SUPER;
import static com.here.xyz.util.Random.randomAlpha;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.XyzSerializable;
import com.here.xyz.filters.Filters;
import com.here.xyz.jobs.datasets.DatasetDescription.Space;
import com.here.xyz.jobs.service.Config;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.util.service.Core;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Pinning replaces the version refs of a job's source by version numbers and records them, so that later compilations of the job
 * read the same versions.
 */
public class DatasetPinningTest {
  private static final String PREFIX = DatasetPinningTest.class.getSimpleName() + "_" + randomAlpha(5);
  private static StubHub hub;
  private static String previousHubEndpoint;

  @BeforeAll
  public static void setUp() throws Exception {
    if (Core.vertx == null)
      Core.vertx = Vertx.vertx();
    if (Config.instance == null)
      new Config();
    hub = new StubHub();
    previousHubEndpoint = com.here.xyz.jobs.steps.Config.instance.HUB_ENDPOINT;
    com.here.xyz.jobs.steps.Config.instance.HUB_ENDPOINT = hub.endpoint();
  }

  @AfterAll
  public static void tearDown() throws Exception {
    com.here.xyz.jobs.steps.Config.instance.HUB_ENDPOINT = previousHubEndpoint;
    hub.close();
  }

  @Test
  public void headIsPinnedInTheContextOfTheFilters() throws Exception {
    String spaceId = PREFIX + "_context";
    hub.setHead(spaceId, DEFAULT, 7);
    hub.setHead(spaceId, SUPER, 12);
    Space space = new Space<>().withId(spaceId).withFilters(new Filters().withContext(SUPER)).withVersionRef(new Ref(Ref.HEAD));
    PinRecord pins = new PinRecord();

    await(space.pin(pins));

    assertEquals(new Ref(12), space.getVersionRef());
    assertEquals(new Ref(12), pins.getPinnedRef(spaceId, new Ref(Ref.HEAD)));
    List<String> statisticsRequests = hub.requests(spaceId + "/statistics");
    assertEquals(1, statisticsRequests.size());
    assertTrue(statisticsRequests.get(0).contains("context=SUPER"), statisticsRequests.get(0));
  }

  @Test
  public void tagIsPinned() throws Exception {
    String spaceId = PREFIX + "_tag";
    hub.setTag(spaceId, "t1", 5);
    Space space = new Space<>().withId(spaceId).withVersionRef(new Ref("t1"));
    PinRecord pins = new PinRecord();

    await(space.pin(pins));

    assertEquals(new Ref(5), space.getVersionRef());
    assertEquals(Map.of(spaceId, Map.of("t1", new Ref(5))), pins.toMap());
  }

  @Test
  public void numericRefIsKeptWithoutRequest() throws Exception {
    String spaceId = PREFIX + "_numeric";
    Space space = new Space<>().withId(spaceId).withVersionRef(new Ref(3));
    PinRecord pins = new PinRecord();

    await(space.pin(pins));

    assertEquals(new Ref(3), space.getVersionRef());
    assertEquals(Map.of(spaceId, Map.of("3", new Ref(3))), pins.toMap());
    assertTrue(hub.requests(spaceId).isEmpty());
  }

  @Test
  public void allVersionsAndNullRefsAreNotPinned() throws Exception {
    String spaceId = PREFIX + "_unpinned";
    Space allVersions = new Space<>().withId(spaceId).withVersionRef(new Ref(Ref.ALL_VERSIONS));
    Space noRef = new Space<>().withId(spaceId).withVersionRef(null);
    PinRecord pins = new PinRecord();

    await(allVersions.pin(pins));
    await(noRef.pin(pins));

    assertEquals(new Ref(Ref.ALL_VERSIONS), allVersions.getVersionRef());
    assertNull(noRef.getVersionRef());
    assertTrue(pins.toMap().isEmpty());
    assertTrue(hub.requests(spaceId).isEmpty());
  }

  @Test
  public void rangeIsPinned() throws Exception {
    String spaceId = PREFIX + "_range";
    hub.setTag(spaceId, "t1", 5);
    hub.setHead(spaceId, 10);
    Space space = new Space<>().withId(spaceId).withVersionRef(new Ref("t1..HEAD"));
    PinRecord pins = new PinRecord();

    await(space.pin(pins));

    assertEquals(new Ref("5..10"), space.getVersionRef());
    assertEquals(Map.of(spaceId, Map.of("t1..HEAD", new Ref("5..10"))), pins.toMap());
  }

  @Test
  public void existingPinIsAppliedWithoutRequest() throws Exception {
    String spaceId = PREFIX + "_existing";
    hub.setHead(spaceId, 10);
    PinRecord pins = new PinRecord();
    pins.putPinnedRef(spaceId, new Ref(Ref.HEAD), new Ref(4));
    Space space = new Space<>().withId(spaceId).withVersionRef(new Ref(Ref.HEAD));

    await(space.pin(pins));

    assertEquals(new Ref(4), space.getVersionRef());
    assertTrue(hub.requests(spaceId).isEmpty());
  }

  @Test
  public void datasetsPinAllContainedSpaces() throws Exception {
    String roadId = PREFIX + "_road";
    String laneId = PREFIX + "_lane";
    hub.setHead(roadId, 10);
    hub.setHead(laneId, 20);
    hub.setTag(laneId, "t1", 5);
    Map<String, DatasetDescription> contained = new LinkedHashMap<>();
    contained.put("road", new Space<>().withId(roadId).withVersionRef(new Ref(Ref.HEAD)));
    contained.put("laneHead", new Space<>().withId(laneId).withVersionRef(new Ref(Ref.HEAD)));
    contained.put("laneTag", new Space<>().withId(laneId).withVersionRef(new Ref("t1")));
    contained.put("missing", null);
    Datasets datasets = new Datasets().withDatasets(contained);
    PinRecord pins = new PinRecord();

    await(datasets.pin(pins));

    assertEquals(new Ref(10), ((Space) contained.get("road")).getVersionRef());
    assertEquals(new Ref(20), ((Space) contained.get("laneHead")).getVersionRef());
    assertEquals(new Ref(5), ((Space) contained.get("laneTag")).getVersionRef());
    assertEquals(Map.of(roadId, Map.of("HEAD", new Ref(10)), laneId, Map.of("HEAD", new Ref(20), "t1", new Ref(5))), pins.toMap());
  }

  @Test
  public void pinRecordJsonRoundTrip() throws Exception {
    PinRecord pins = new PinRecord();
    pins.putPinnedRef("road", new Ref(Ref.HEAD), new Ref(10));
    pins.putPinnedRef("lane", new Ref("t1"), new Ref(5));

    String json = XyzSerializable.serialize(pins);
    assertEquals("{\"lane\":{\"t1\":\"5\"},\"road\":{\"HEAD\":\"10\"}}", json);
    PinRecord deserialized = XyzSerializable.deserialize(json, PinRecord.class);
    assertEquals(pins.toMap(), deserialized.toMap());
    assertEquals(new Ref(10), deserialized.getPinnedRef("road", new Ref(Ref.HEAD)));

    String emptyJson = XyzSerializable.serialize(new PinRecord());
    assertEquals("{}", emptyJson);
    PinRecord empty = XyzSerializable.deserialize(emptyJson, PinRecord.class);
    assertNotNull(empty);
    assertTrue(empty.toMap().isEmpty());
  }

  @Test
  public void submittedRefIsFoundByItsPin() {
    PinRecord pins = new PinRecord();
    pins.putPinnedRef("road", new Ref("t1"), new Ref(10));
    pins.putPinnedRef("road", new Ref(Ref.HEAD), new Ref(10));
    pins.putPinnedRef("road", new Ref("t2"), new Ref(8));

    assertEquals(new Ref(Ref.HEAD), pins.getSubmittedRef("road", new Ref(10)));
    assertEquals(new Ref("t2"), pins.getSubmittedRef("road", new Ref(8)));
    assertNull(pins.getSubmittedRef("road", new Ref(11)));
    assertNull(pins.getSubmittedRef("lane", new Ref(10)));
  }

  private static <T> T await(Future<T> future) throws Exception {
    return future.toCompletionStage().toCompletableFuture().get(30, SECONDS);
  }
}
