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

import static com.here.xyz.models.hub.Space.TABLE_NAME;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.here.xyz.events.ContextAwareEvent.SpaceContext;
import com.here.xyz.jobs.steps.Config;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.models.hub.Space;
import com.here.xyz.models.hub.Space.ConnectorRef;
import com.here.xyz.models.hub.Space.Extension;
import com.here.xyz.responses.StatisticsResponse;
import com.here.xyz.responses.StatisticsResponse.Value;
import com.here.xyz.util.web.HubWebClient;
import com.here.xyz.util.web.XyzWebClient.WebClientException;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The submit-time preparation the claims rely on: loading H, resolving the copy source ref and storing the bound base version.
 */
class ClaimPrepareTest {
  private static final int HISTORY = 1_000_000_000;

  @BeforeAll
  static void initConfig() {
    if (Config.instance == null)
      new Config();
  }

  @Test
  void nextVersionLoadsHOnlyWhenUnset() throws Exception {
    StubHubWebClient hub = new StubHubWebClient().with(space("t", HISTORY), 42);
    TestNextVersion step = new TestNextVersion(hub).withSpaceId("t");
    step.prepare(null, null);
    assertEquals(42, step.getMaxSpaceVersion());
    assertEquals(1, hub.statisticsCalls);

    StubHubWebClient otherHub = new StubHubWebClient().with(space("t", HISTORY), 42);
    TestNextVersion preset = new TestNextVersion(otherHub).withSpaceId("t").withMaxSpaceVersion(7);
    preset.prepare(null, null);
    assertEquals(7, preset.getMaxSpaceVersion());
    assertEquals(0, otherHub.statisticsCalls);
  }

  @Test
  void hubErrorsLeaveHUnknown() throws Exception {
    StubHubWebClient hub = new StubHubWebClient().with(space("t", HISTORY), 42);
    hub.failStatistics = true;
    TestNextVersion step = new TestNextVersion(hub).withSpaceId("t");
    step.prepare(null, null);
    assertEquals(-1, step.getMaxSpaceVersion());

    //A statistics response without a max version
    StubHubWebClient incompleteHub = new StubHubWebClient().with(space("t", HISTORY), null);
    TestCopyPost post = (TestCopyPost) new TestCopyPost(incompleteHub).withSpaceId("t");
    post.prepare(null, null);
    assertEquals(-1, post.getMaxSpaceVersion());

    //The space can not be loaded
    TestNextVersion missingSpace = new TestNextVersion(new StubHubWebClient()).withSpaceId("t");
    missingSpace.prepare(null, null);
    assertEquals(-1, missingSpace.getMaxSpaceVersion());
  }

  @Test
  void copyPostLoadsHOnlyWhenUnset() throws Exception {
    StubHubWebClient hub = new StubHubWebClient().with(space("t", HISTORY), 42);
    TestCopyPost step = (TestCopyPost) new TestCopyPost(hub).withSpaceId("t");
    step.prepare(null, null);
    assertEquals(42, step.getMaxSpaceVersion());

    TestCopyPost preset = (TestCopyPost) new TestCopyPost(hub).withSpaceId("t").withMaxSpaceVersion(7);
    preset.prepare(null, null);
    assertEquals(7, preset.getMaxSpaceVersion());
    assertEquals(1, hub.statisticsCalls);
  }

  @Test
  void copyLoadsTheTargetHOnlyWhenUnset() throws Exception {
    StubHubWebClient hub = copyHub(HISTORY);
    TestCopy step = copy(hub, new Ref(3));
    step.prepare(null, null);
    assertEquals(42, step.getTargetMaxSpaceVersion());

    TestCopy preset = (TestCopy) copy(copyHub(HISTORY), new Ref(3)).withTargetMaxSpaceVersion(7);
    preset.prepare(null, null);
    assertEquals(7, preset.getTargetMaxSpaceVersion());
  }

  @Test
  void copyResolvesTheSourceRefWithHistory() throws Exception {
    for (Ref ref : new Ref[] {new Ref(Ref.HEAD), null}) {
      TestCopy step = copy(copyHub(HISTORY), ref);
      step.prepare(null, null);
      assertEquals(new Ref(20), step.getSourceVersionRef());
    }

    TestCopy tagged = copy(copyHub(HISTORY), new Ref("release"));
    tagged.prepare(null, null);
    assertEquals(new Ref(12), tagged.getSourceVersionRef());

    StubHubWebClient hub = copyHub(HISTORY);
    TestCopy numeric = copy(hub, new Ref(3));
    numeric.prepare(null, null);
    assertEquals(new Ref(3), numeric.getSourceVersionRef());
    assertEquals(0, hub.resolveCalls);
  }

  @Test
  void copyKeepsTheSourceRefWithoutHistory() throws Exception {
    StubHubWebClient hub = copyHub(1);
    TestCopy head = copy(hub, new Ref(Ref.HEAD));
    head.prepare(null, null);
    assertEquals(new Ref(Ref.HEAD), head.getSourceVersionRef());

    TestCopy unset = copy(hub, null);
    unset.prepare(null, null);
    assertNull(unset.getSourceVersionRef());
    assertEquals(0, hub.resolveCalls);
  }

  @Test
  void copyKeepsTheSourceRefIfResolutionFails() throws Exception {
    StubHubWebClient hub = copyHub(HISTORY);
    hub.failResolve = true;
    TestCopy step = copy(hub, new Ref("release"));
    step.prepare(null, null);
    assertEquals(new Ref("release"), step.getSourceVersionRef());
    assertEquals(1, hub.resolveCalls);
  }

  @Test
  void exportStoresTheBoundBaseVersion() throws Exception {
    StubHubWebClient hub = new StubHubWebClient()
        .with(space("comp", HISTORY).withExtension(new Extension().withSpaceId("base").withVersion(4L)), 9)
        .with(space("base", HISTORY), 30);
    TestExport pinned = (TestExport) new TestExport(hub).withSpaceId("comp").withVersionRef(new Ref(9));
    pinned.prepare(null, null);
    assertEquals(4L, pinned.getBoundBaseVersion());

    StubHubWebClient unpinnedHub = new StubHubWebClient()
        .with(space("comp", HISTORY).withExtension(new Extension().withSpaceId("base")), 9)
        .with(space("base", HISTORY), 30);
    TestExport unpinned = (TestExport) new TestExport(unpinnedHub).withSpaceId("comp").withVersionRef(new Ref(9));
    unpinned.prepare(null, null);
    assertNull(unpinned.getBoundBaseVersion());

    TestExport plain = (TestExport) new TestExport(new StubHubWebClient().with(space("s", HISTORY), 9)).withSpaceId("s")
        .withVersionRef(new Ref(9));
    plain.prepare(null, null);
    assertNull(plain.getBoundBaseVersion());
  }

  private static StubHubWebClient copyHub(int sourceVersionsToKeep) {
    StubHubWebClient hub = new StubHubWebClient().with(space("s", sourceVersionsToKeep), 20).with(space("t", HISTORY), 42);
    hub.tags.put("release", 12L);
    return hub;
  }

  private static TestCopy copy(StubHubWebClient hub, Ref sourceVersionRef) {
    return (TestCopy) new TestCopy(hub).withSpaceId("s").withTargetSpaceId("t").withSourceVersionRef(sourceVersionRef);
  }

  private static Space space(String id, int versionsToKeep) {
    return new Space().withId(id).withVersionsToKeep(versionsToKeep)
        .withStorage(new ConnectorRef().withId("psql").withParams(new HashMap<>(Map.of(TABLE_NAME, id + "_table"))));
  }

  private static class TestNextVersion extends GetNextSpaceVersion<TestNextVersion> {
    private final HubWebClient hub;

    private TestNextVersion(HubWebClient hub) {
      this.hub = hub;
    }

    @Override
    protected HubWebClient hubWebClient() {
      return hub;
    }
  }

  private static class TestCopyPost extends CopySpacePost {
    private final HubWebClient hub;

    private TestCopyPost(HubWebClient hub) {
      this.hub = hub;
    }

    @Override
    protected HubWebClient hubWebClient() {
      return hub;
    }
  }

  private static class TestCopy extends CopySpace {
    private final HubWebClient hub;

    private TestCopy(HubWebClient hub) {
      this.hub = hub;
    }

    @Override
    protected HubWebClient hubWebClient() {
      return hub;
    }
  }

  private static class TestExport extends ExportSpaceToFiles {
    private final HubWebClient hub;

    private TestExport(HubWebClient hub) {
      this.hub = hub;
    }

    @Override
    protected HubWebClient hubWebClient() {
      return hub;
    }
  }

  private static class StubHubWebClient extends HubWebClient {
    private final Map<String, Space> spaces = new HashMap<>();
    private final Map<String, Long> maxVersions = new HashMap<>();
    private final Map<String, Long> tags = new HashMap<>();
    private boolean failStatistics;
    private boolean failResolve;
    private int statisticsCalls;
    private int resolveCalls;

    private StubHubWebClient() {
      super("http://localhost");
    }

    StubHubWebClient with(Space space, Integer maxVersion) {
      spaces.put(space.getId(), space);
      maxVersions.put(space.getId(), maxVersion == null ? null : maxVersion.longValue());
      return this;
    }

    @Override
    public Space loadSpace(String spaceId, boolean skipLocalCache) throws WebClientException {
      Space space = spaces.get(spaceId);
      if (space == null)
        throw new WebClientException("Unknown space " + spaceId);
      return space;
    }

    @Override
    public StatisticsResponse loadSpaceStatistics(String spaceId, SpaceContext context, boolean skipCache, boolean fastMode)
        throws WebClientException {
      statisticsCalls++;
      if (failStatistics)
        throw new WebClientException("Statistics are not available");
      StatisticsResponse statistics = new StatisticsResponse().withMinVersion(new Value<>(0L));
      Long maxVersion = maxVersions.get(spaceId);
      return maxVersion == null ? statistics : statistics.withMaxVersion(new Value<>(maxVersion));
    }

    @Override
    public Ref resolveRef(String spaceId, SpaceContext context, Ref ref) throws WebClientException {
      resolveCalls++;
      if (failResolve)
        throw new WebClientException("The ref can not be resolved");
      if (ref.isOnlyNumeric())
        return ref;
      return new Ref(ref.isTag() ? tags.get(ref.getTag()) : maxVersions.get(spaceId));
    }
  }
}
