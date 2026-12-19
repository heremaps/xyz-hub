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

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class GetFeaturesByBBoxTweakedTest {

  @Test
  void aSingleHeadIsVeryLargeFrom350MRows() {
    assertFalse(GetFeaturesByBBoxTweaked.isVeryLargeSpace("349999999~t_head"));
    assertTrue(GetFeaturesByBBoxTweaked.isVeryLargeSpace("350000000~t_head"));
    assertFalse(GetFeaturesByBBoxTweaked.isVeryLargeSpace("-1~t_head"));
  }

  @Test
  void theRowsOfAllLeavesAreSummed() {
    //16 leaves of 22M rows each, none of them above the threshold on its own
    String leaves = IntStream.range(0, 16).mapToObj(remainder -> "22000000~t_head_h" + remainder).collect(Collectors.joining(","));
    assertTrue(GetFeaturesByBBoxTweaked.isVeryLargeSpace(leaves));
    assertFalse(GetFeaturesByBBoxTweaked.isVeryLargeSpace(leaves.replace("22000000~", "21000000~")));
  }

  @Test
  void missingOrMalformedEstimatesAreNotVeryLarge() {
    assertFalse(GetFeaturesByBBoxTweaked.isVeryLargeSpace(null));
    assertFalse(GetFeaturesByBBoxTweaked.isVeryLargeSpace(""));
    assertFalse(GetFeaturesByBBoxTweaked.isVeryLargeSpace("t_head"));
    assertFalse(GetFeaturesByBBoxTweaked.isVeryLargeSpace("many~t_head"));
    assertFalse(GetFeaturesByBBoxTweaked.isVeryLargeSpace("99999999999999999999~t_head"));
  }
}
