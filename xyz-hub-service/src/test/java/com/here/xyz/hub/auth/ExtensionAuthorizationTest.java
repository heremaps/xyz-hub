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

package com.here.xyz.hub.auth;

import static com.here.xyz.hub.auth.XyzHubActionMatrix.READ_FEATURES;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.events.ContextAwareEvent.SpaceContext;
import com.here.xyz.hub.connectors.models.Space;
import com.here.xyz.models.hub.Space.Extension;
import com.here.xyz.models.hub.jwt.AttributeMap;
import java.util.List;
import org.junit.jupiter.api.Test;

public class ExtensionAuthorizationTest {

  private static final String OWNER = "owner-1";
  private static final String OTHER_OWNER = "owner-2";

  @Test
  public void extendingRequiresReadingEveryExtendedSpace() {
    XyzHubActionMatrix requestRights = new XyzHubActionMatrix();
    Authorization.requireReadingExtendedSpaces(requestRights, List.of(space("base-1", OTHER_OWNER), space("base-2", OTHER_OWNER)));

    assertEquals(2, requestRights.get(READ_FEATURES).size());
    assertFalse(readRights(OWNER).matches(requestRights));
    assertTrue(readRights(OTHER_OWNER).matches(requestRights));
  }

  @Test
  public void extendingASharedSpaceRequiresNoRightOnIt() {
    XyzHubActionMatrix requestRights = new XyzHubActionMatrix();
    Authorization.requireReadingExtendedSpaces(requestRights, List.of((Space) space("shared-base", OTHER_OWNER).withShared(true)));

    assertNull(requestRights.get(READ_FEATURES));
  }

  @Test
  public void noExtendedSpaces() {
    XyzHubActionMatrix requestRights = new XyzHubActionMatrix();
    Authorization.requireReadingExtendedSpaces(requestRights, null);
    Authorization.requireReadingExtendedSpaces(requestRights, List.of());

    assertTrue(requestRights.isEmpty());
  }

  @Test
  public void extensionEdits() {
    Space plain = space("space", OWNER);
    Space extendingA = (Space) space("space", OWNER).withExtension(new Extension().withSpaceId("a"));
    Space extendingB = (Space) space("space", OWNER).withExtension(new Extension().withSpaceId("b"));

    assertTrue(SpaceAuthorization.isExtensionEdit(true, null, extendingA));
    assertFalse(SpaceAuthorization.isExtensionEdit(true, null, plain));
    assertTrue(SpaceAuthorization.isExtensionEdit(false, plain, extendingA));
    assertTrue(SpaceAuthorization.isExtensionEdit(false, extendingA, extendingB));
    assertFalse(SpaceAuthorization.isExtensionEdit(false, extendingA, extendingA));
    assertFalse(SpaceAuthorization.isExtensionEdit(false, extendingA, plain));
  }

  @Test
  public void writesOutsideTheExtensionContextRequireReadingBothLevels() {
    Space base = space("base", OTHER_OWNER);
    Space middle = space("middle", OWNER);
    middle.setExtension(new Extension().withSpaceId("base"));
    middle.getExtension().resolvedSpace = base;
    Space composite = space("composite", OWNER);
    composite.setExtension(new Extension().withSpaceId("middle"));
    composite.getExtension().resolvedSpace = middle;

    XyzHubActionMatrix requestRights = FeatureAuthorization.extendedSpacesReadRights(composite, SpaceContext.DEFAULT);
    assertEquals(2, requestRights.get(READ_FEATURES).size());
    assertFalse(readRights(OWNER).matches(requestRights));
    assertTrue(FeatureAuthorization.extendedSpacesReadRights(composite, SpaceContext.EXTENSION).isEmpty());
    assertTrue(FeatureAuthorization.extendedSpacesReadRights(space("plain", OWNER), SpaceContext.DEFAULT).isEmpty());

    base.setShared(true);
    assertTrue(readRights(OWNER).matches(FeatureAuthorization.extendedSpacesReadRights(composite, SpaceContext.DEFAULT)));
  }

  @Test
  public void anUnresolvedExtendedSpaceIsDenied() {
    Space composite = (Space) space("composite", OWNER).withExtension(new Extension().withSpaceId("base"));
    assertThrows(IllegalStateException.class, () -> FeatureAuthorization.extendedSpacesReadRights(composite, SpaceContext.DEFAULT));
  }

  private static XyzHubActionMatrix readRights(String owner) {
    return new XyzHubActionMatrix().readFeatures(new AttributeMap().withValue(XyzHubAttributeMap.OWNER, owner));
  }

  private static Space space(String id, String owner) {
    Space space = new Space();
    space.setId(id);
    space.setOwner(owner);
    return space;
  }
}
