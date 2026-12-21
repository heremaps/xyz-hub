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
import static com.here.xyz.hub.auth.XyzHubActionMatrix.UPDATE_FEATURES;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.hub.connectors.models.Space;
import com.here.xyz.hub.task.ModifyFeatureOp;
import com.here.xyz.models.geojson.implementation.Feature;
import com.here.xyz.hub.task.ModifyFeatureOp.FeatureEntry;
import com.here.xyz.models.hub.FeatureModificationList.ConflictResolution;
import com.here.xyz.models.hub.FeatureModificationList.IfExists;
import com.here.xyz.models.hub.FeatureModificationList.IfNotExists;
import com.here.xyz.models.hub.Ref;
import com.here.xyz.models.hub.jwt.AttributeMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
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

  @Test
  public void featureAccessIsDeniedWithoutAnyFeatureRightOnTheSpace() {
    assertFalse(FeatureAuthorization.hasAnyFeatureRight(space(), null));
    assertFalse(FeatureAuthorization.hasAnyFeatureRight(space(), new XyzHubActionMatrix()));
    assertFalse(FeatureAuthorization.hasAnyFeatureRight(space(), new XyzHubActionMatrix()
        .readFeatures(ownedBy(OTHER_OWNER))
        .createFeatures(ownedBy(OTHER_OWNER))
        .updateFeatures(ownedBy(OTHER_OWNER))
        .deleteFeatures(ownedBy(OTHER_OWNER))));
    assertFalse(FeatureAuthorization.hasAnyFeatureRight(space(), new XyzHubActionMatrix()
        .manageSpaces(ownedBy(OWNER))));
  }

  @Test
  public void featureAccessIsAllowedWithAnyOneFeatureRightOnTheSpace() {
    assertTrue(FeatureAuthorization.hasAnyFeatureRight(space(), new XyzHubActionMatrix().readFeatures(ownedBy(OWNER))));
    assertTrue(FeatureAuthorization.hasAnyFeatureRight(space(), new XyzHubActionMatrix().createFeatures(ownedBy(OWNER))));
    assertTrue(FeatureAuthorization.hasAnyFeatureRight(space(), new XyzHubActionMatrix().updateFeatures(ownedBy(OWNER))));
    assertTrue(FeatureAuthorization.hasAnyFeatureRight(space(), new XyzHubActionMatrix().deleteFeatures(ownedBy(OWNER))));
    assertTrue(FeatureAuthorization.hasAnyFeatureRight(space(), new XyzHubActionMatrix()
        .createFeatures(new AttributeMap().withValue(XyzHubAttributeMap.SPACE, "space-1"))));
  }

  @Test
  public void strategiesNeedTheRightOfAnActionTheyAllow() {
    XyzHubActionMatrix readOnly = new XyzHubActionMatrix().readFeatures(ownedBy(OWNER));
    XyzHubActionMatrix createOnly = new XyzHubActionMatrix().createFeatures(ownedBy(OWNER));
    XyzHubActionMatrix updateOnly = new XyzHubActionMatrix().updateFeatures(ownedBy(OWNER));
    XyzHubActionMatrix deleteOnly = new XyzHubActionMatrix().deleteFeatures(ownedBy(OWNER));

    //PATCH of an existing feature, nothing for a missing one (e.g. PATCH /features/{id})
    ModifyFeatureOp patch = op(IfNotExists.ERROR, IfExists.PATCH);
    assertTrue(FeatureAuthorization.strategiesAllowed(space(), patch, false, updateOnly));
    assertFalse(FeatureAuthorization.strategiesAllowed(space(), patch, false, readOnly));
    assertFalse(FeatureAuthorization.strategiesAllowed(space(), patch, false, createOnly));

    //Upsert (POST /features): updating or creating is enough
    ModifyFeatureOp upsert = op(IfNotExists.CREATE, IfExists.PATCH);
    assertTrue(FeatureAuthorization.strategiesAllowed(space(), upsert, false, createOnly));
    assertTrue(FeatureAuthorization.strategiesAllowed(space(), upsert, false, updateOnly));
    assertFalse(FeatureAuthorization.strategiesAllowed(space(), upsert, false, readOnly));

    //DELETE /features/{id}
    ModifyFeatureOp delete = op(IfNotExists.RETAIN, IfExists.DELETE);
    assertTrue(FeatureAuthorization.strategiesAllowed(space(), delete, false, deleteOnly));
    assertFalse(FeatureAuthorization.strategiesAllowed(space(), delete, false, readOnly));

    //Only retaining or failing still reveals whether a feature exists, so it needs readFeatures
    ModifyFeatureOp retain = op(IfNotExists.ERROR, IfExists.RETAIN);
    assertTrue(FeatureAuthorization.strategiesAllowed(space(), retain, false, readOnly));
    assertFalse(FeatureAuthorization.strategiesAllowed(space(), retain, false, createOnly));

    //Every entry has to be covered
    ModifyFeatureOp mixed = new ModifyFeatureOp(List.of(entry("a", IfNotExists.CREATE, IfExists.RETAIN),
        entry("b", IfNotExists.RETAIN, IfExists.DELETE)), false);
    assertFalse(FeatureAuthorization.strategiesAllowed(space(), mixed, false, createOnly));

    //Rights of another owner and no rights at all
    assertFalse(FeatureAuthorization.strategiesAllowed(space(), upsert, false,
        new XyzHubActionMatrix().createFeatures(ownedBy(OTHER_OWNER)).updateFeatures(ownedBy(OTHER_OWNER))));
    assertFalse(FeatureAuthorization.strategiesAllowed(space(), upsert, false, null));
  }

  @Test
  public void aRequestMixingOperationsNeedsTheRightOfEachOperation() {
    //retain of an existing feature (READ), create of a missing one (CREATE), patch (UPDATE) and delete (DELETE) of existing ones
    ModifyFeatureOp mixed = new ModifyFeatureOp(List.of(
        loaded(entry("read", IfNotExists.ERROR, IfExists.RETAIN), true),
        loaded(entry("create", IfNotExists.CREATE, IfExists.PATCH), false),
        loaded(entry("update", IfNotExists.CREATE, IfExists.PATCH), true),
        loaded(entry("delete", IfNotExists.CREATE, IfExists.DELETE), true)), false);

    XyzHubActionMatrix requestRights = FeatureAuthorization.conditionalOpRights(space(), mixed, false);
    assertEquals(Set.of(XyzHubActionMatrix.READ_FEATURES, XyzHubActionMatrix.CREATE_FEATURES, UPDATE_FEATURES, DELETE_FEATURES),
        requestRights.keySet());

    XyzHubActionMatrix all = new XyzHubActionMatrix().readFeatures(ownedBy(OWNER)).createFeatures(ownedBy(OWNER))
        .updateFeatures(ownedBy(OWNER)).deleteFeatures(ownedBy(OWNER));
    assertTrue(all.matches(requestRights));
    assertFalse(new XyzHubActionMatrix().readFeatures(ownedBy(OWNER)).matches(requestRights));
    assertFalse(new XyzHubActionMatrix().readFeatures(ownedBy(OWNER)).createFeatures(ownedBy(OWNER)).updateFeatures(ownedBy(OWNER))
        .matches(requestRights));
  }

  @Test
  public void createNextToUpdateNeedsBothRights() {
    ModifyFeatureOp createAndUpdate = new ModifyFeatureOp(List.of(
        loaded(entry("create", IfNotExists.CREATE, IfExists.PATCH), false),
        loaded(entry("update", IfNotExists.CREATE, IfExists.PATCH), true)), false);
    XyzHubActionMatrix requestRights = FeatureAuthorization.conditionalOpRights(space(), createAndUpdate, false);
    assertFalse(new XyzHubActionMatrix().createFeatures(ownedBy(OWNER)).matches(requestRights));
    assertTrue(new XyzHubActionMatrix().createFeatures(ownedBy(OWNER)).updateFeatures(ownedBy(OWNER)).matches(requestRights));
  }

  @Test
  public void eraseNeedsTheRightToDeleteFeaturesBeforeLoading() {
    assertTrue(FeatureAuthorization.strategiesAllowed(space(), emptyOp(), true,
        new XyzHubActionMatrix().deleteFeatures(ownedBy(OWNER))));
    assertFalse(FeatureAuthorization.strategiesAllowed(space(), emptyOp(), true,
        new XyzHubActionMatrix().readFeatures(ownedBy(OWNER)).updateFeatures(ownedBy(OWNER))));
  }

  private static ModifyFeatureOp op(IfNotExists ifNotExists, IfExists ifExists) {
    return new ModifyFeatureOp(List.of(entry("f", ifNotExists, ifExists)), false);
  }

  private static FeatureEntry entry(String id, IfNotExists ifNotExists, IfExists ifExists) {
    return new FeatureEntry(new HashMap<>(Map.of("id", id, "type", "Feature")), ifNotExists, ifExists, ConflictResolution.ERROR,
        new Ref(Ref.HEAD));
  }

  /**
   * Sets the loaded head of an entry, as loadObjects does: an entry with a head is about an existing feature.
   */
  private static FeatureEntry loaded(FeatureEntry entry, boolean exists) {
    entry.head = exists ? new Feature().withId((String) entry.input.get("id")) : null;
    return entry;
  }

  private static AttributeMap ownedBy(String owner) {
    return new AttributeMap().withValue(XyzHubAttributeMap.OWNER, owner);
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
}
