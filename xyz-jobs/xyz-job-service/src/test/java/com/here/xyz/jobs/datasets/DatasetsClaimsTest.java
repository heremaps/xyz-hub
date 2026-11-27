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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.jobs.datasets.DatasetDescription.Space;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.claims.ClaimDeclarations;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The claims a {@link Datasets} declares from the datasets it contains.
 */
public class DatasetsClaimsTest {

  @Test
  public void mergesTheClaimsOfItsDatasetsForTheSameDirection() {
    Datasets datasets = datasets("a", new ClaimingDataset("a"), "files", new Files<>(), "b", new ClaimingDataset("b"));
    assertEquals(List.of(Claim.exclusive("a"), Claim.exclusive("b")), datasets.declareClaims(true));
    assertEquals(List.of(), datasets.declareClaims(false));
  }

  @Test
  public void anUndeclaredDatasetMakesItUndeclared() {
    for (DatasetDescription undeclared : List.of(new DatasetDescription.Map(), new Spaces<>().withSpaceIds(List.of("s")),
        new CustomSpace(), new CustomDatasets().withDatasets(Map.of("a", new ClaimingDataset("a"))))) {
      Datasets datasets = datasets("a", new ClaimingDataset("a"), "undeclared", undeclared);
      assertNull(datasets.declareClaims(true), undeclared.getClass().getSimpleName());
      assertNull(datasets.declareClaims(false), undeclared.getClass().getSimpleName());
    }
  }

  @Test
  public void aDatasetDeclaringNullMakesItUndeclared() {
    assertNull(datasets("a", new ClaimingDataset("a"), "null", new NullDeclaringDataset()).declareClaims(true));
    assertNull(datasets("a", new ClaimingDataset("a"), "missing", null).declareClaims(true));
  }

  @Test
  public void nestedDatasetsMerge() {
    Datasets inner = datasets("b", new ClaimingDataset("b"), "space", new Space<>().withId("s"));
    assertEquals(List.of(Claim.exclusive("a"), Claim.exclusive("b")), datasets("a", new ClaimingDataset("a"), "inner", inner)
        .declareClaims(true));
    assertNull(datasets("a", new ClaimingDataset("a"), "inner", datasets("map", new DatasetDescription.Map()))
        .declareClaims(true));
  }

  @Test
  public void withoutDatasetsItIsUndeclared() {
    assertNull(new Datasets().declareClaims(true));
    assertNull(new Datasets().declareClaims(false));
  }

  @Test
  public void emptyDatasetsAddNoClaims() {
    assertEquals(List.of(), new Datasets().withDatasets(Map.of()).declareClaims(true));
    assertEquals(List.of(), new Datasets().withDatasets(Map.of()).declareClaims(false));
  }

  @Test
  public void onlyTheExactClassDeclares() {
    assertTrue(ClaimDeclarations.declaresItself(Datasets.class, "declareClaims", boolean.class));
    assertFalse(ClaimDeclarations.declaresItself(CustomDatasets.class, "declareClaims", boolean.class));
  }

  //Helpers

  public static class ClaimingDataset extends DatasetDescription {
    private final String key;

    ClaimingDataset(String key) {
      this.key = key;
    }

    @Override
    public String getKey() {
      return key;
    }

    @Override
    public List<Claim> declareClaims(boolean asTarget) {
      return asTarget ? List.of(Claim.exclusive(key)) : List.of();
    }
  }

  public static class NullDeclaringDataset extends DatasetDescription {
    @Override
    public String getKey() {
      return null;
    }

    @Override
    public List<Claim> declareClaims(boolean asTarget) {
      return null;
    }
  }

  public static class CustomSpace extends Space<CustomSpace> {}

  public static class CustomDatasets extends Datasets {}

  private static Datasets datasets(Object... namesAndDatasets) {
    Map<String, DatasetDescription> datasets = new LinkedHashMap<>();
    for (int i = 0; i < namesAndDatasets.length; i += 2)
      datasets.put((String) namesAndDatasets[i], (DatasetDescription) namesAndDatasets[i + 1]);
    return new Datasets().withDatasets(datasets);
  }
}
