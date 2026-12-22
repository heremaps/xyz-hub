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

import static com.here.xyz.hub.auth.XyzHubActionMatrix.DELETE_FEATURES;
import static com.here.xyz.hub.auth.XyzHubActionMatrix.READ_FEATURES;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.events.ContextAwareEvent.SpaceContext;
import com.here.xyz.hub.connectors.models.Space;
import com.here.xyz.hub.task.ModifyFeatureOp;
import com.here.xyz.models.hub.Space.Extension;
import com.here.xyz.models.hub.jwt.AttributeMap;
import java.util.List;
import org.junit.jupiter.api.Test;

public class FeatureAuthorizationTest {

  private static final String OWNER = "owner-1";
  private static final String OTHER_OWNER = "owner-2";

  @Test
  public void eraseContentRequiresTheRightToDeleteFeatures() {
    XyzHubActionMatrix requestRights = FeatureAuthorization.conditionalOpRights(space(), emptyOp(), true);

    assertEquals(List.of(DELETE_FEATURES), List.copyOf(requestRights.keySet()));
    assertEquals(1, requestRights.get(DELETE_FEATURES).size());
  }

  @Test
  public void eraseContentIsDeniedWithoutTheRightToDeleteFeatures() {
    XyzHubActionMatrix tokenRights = new XyzHubActionMatrix()
        .readFeatures(new AttributeMap().withValue(XyzHubAttributeMap.OWNER, OWNER))
        .createFeatures(new AttributeMap().withValue(XyzHubAttributeMap.OWNER, OWNER))
        .updateFeatures(new AttributeMap().withValue(XyzHubAttributeMap.OWNER, OWNER));

    assertFalse(tokenRights.matches(FeatureAuthorization.conditionalOpRights(space(), emptyOp(), true)));
  }

  @Test
  public void eraseContentIsDeniedWithTheRightToDeleteFeaturesOfAnotherOwner() {
    XyzHubActionMatrix tokenRights = new XyzHubActionMatrix().deleteFeatures(new AttributeMap().withValue(XyzHubAttributeMap.OWNER, OTHER_OWNER));

    assertFalse(tokenRights.matches(FeatureAuthorization.conditionalOpRights(space(), emptyOp(), true)));
  }

  @Test
  public void eraseContentIsAllowedWithTheRightToDeleteFeaturesOfTheSpace() {
    XyzHubActionMatrix ownerRights = new XyzHubActionMatrix().deleteFeatures(new AttributeMap().withValue(XyzHubAttributeMap.OWNER, OWNER));
    XyzHubActionMatrix spaceRights = new XyzHubActionMatrix().deleteFeatures(new AttributeMap().withValue(XyzHubAttributeMap.SPACE, "space-1"));

    assertTrue(ownerRights.matches(FeatureAuthorization.conditionalOpRights(space(), emptyOp(), true)));
    assertTrue(spaceRights.matches(FeatureAuthorization.conditionalOpRights(space(), emptyOp(), true)));
  }

  private static Space space() {
    Space space = new Space();
    space.setId("space-1");
    space.setOwner(OWNER);
    return space;
  }

  private static ModifyFeatureOp emptyOp() {
    return new ModifyFeatureOp(List.of(), false);
  }

  @Test
  public void writesOutsideTheExtensionContextRequireReadingBothLevels() {
    Space base = ownedSpace("base", OTHER_OWNER);
    Space middle = ownedSpace("middle", OWNER);
    middle.setExtension(new Extension().withSpaceId("base"));
    middle.getExtension().resolvedSpace = base;
    Space composite = ownedSpace("composite", OWNER);
    composite.setExtension(new Extension().withSpaceId("middle"));
    composite.getExtension().resolvedSpace = middle;

    XyzHubActionMatrix requestRights = FeatureAuthorization.extendedSpacesReadRights(composite, SpaceContext.DEFAULT);
    assertEquals(2, requestRights.get(READ_FEATURES).size());
    assertFalse(readRights(OWNER).matches(requestRights));
    assertTrue(FeatureAuthorization.extendedSpacesReadRights(composite, SpaceContext.EXTENSION).isEmpty());
    assertTrue(FeatureAuthorization.extendedSpacesReadRights(ownedSpace("plain", OWNER), SpaceContext.DEFAULT).isEmpty());
  }

  @Test
  public void anUnresolvedExtendedSpaceIsDenied() {
    Space composite = (Space) ownedSpace("composite", OWNER).withExtension(new Extension().withSpaceId("base"));
    assertThrows(IllegalStateException.class, () -> FeatureAuthorization.extendedSpacesReadRights(composite, SpaceContext.DEFAULT));
  }

  private static Space ownedSpace(String id, String owner) {
    Space space = new Space();
    space.setId(id);
    space.setOwner(owner);
    return space;
  }

  private static XyzHubActionMatrix readRights(String owner) {
    return new XyzHubActionMatrix().readFeatures(new AttributeMap().withValue(XyzHubAttributeMap.OWNER, owner));
  }
}
