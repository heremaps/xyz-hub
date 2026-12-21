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

package com.here.xyz.hub.util.diff;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.here.xyz.hub.util.diff.Patcher.MergeConflictException;
import com.here.xyz.models.hub.FeatureModificationList.ConflictResolution;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The message of a merge conflict goes into the response: it must not contain the stored values the differences carry.
 */
public class PatcherConflictMessageTest {

  @Test
  public void mergeConflictNamesNoValues() {
    Map<String, Object> base = Map.of("properties", Map.of("name", "base"));
    Difference stored = Patcher.getDifference(base, Map.of("properties", Map.of("name", "storedSecret")));
    Difference requested = Patcher.getDifference(base, Map.of("properties", Map.of("name", "requested")));

    MergeConflictException e = assertThrows(MergeConflictException.class,
        () -> Patcher.mergeDifferences(stored, requested, ConflictResolution.ERROR));

    assertEquals(Patcher.MERGE_CONFLICT, e.getMessage());
    assertFalse(e.getMessage().contains("storedSecret"));
  }
}
