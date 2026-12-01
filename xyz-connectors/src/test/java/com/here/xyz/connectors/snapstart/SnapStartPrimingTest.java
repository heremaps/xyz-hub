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

package com.here.xyz.connectors.snapstart;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.here.xyz.connectors.snapstart.ConnectorPriming.Result;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * The primings of this test are listed in the test resources (META-INF/services).
 */
public class SnapStartPrimingTest {
  private static final AtomicInteger counted = new AtomicInteger();

  @Test
  public void onlySnapStartRegistersThePriming() {
    assertTrue(SnapStart.snapStart("snap-start"));
    assertFalse(SnapStart.snapStart("on-demand"));
    assertFalse(SnapStart.snapStart("provisioned-concurrency"));
    assertFalse(SnapStart.snapStart(null));
  }

  @Test
  public void aFailingPrimingNeitherThrowsNorStopsTheOthers() {
    int before = counted.get();
    new SnapStartPriming().beforeCheckpoint(null);
    assertEquals(before + 1, counted.get());

    List<Result> results = SnapStartPriming.primeAll();
    assertEquals(List.of("failing", "counting"), results.stream().map(Result::name).toList());

    Result failing = results.get(0);
    //The failing step is recorded, the steps after it ran
    assertEquals(List.of("throws", "error", "after"), List.copyOf(failing.stepMillis().keySet()));
    assertEquals(2, failing.failures().size());
    assertTrue(failing.failures().get(0).startsWith("throws: java.lang.IllegalStateException"));
    assertTrue(failing.failures().get(1).startsWith("error: java.lang.NoClassDefFoundError"));
    assertEquals(1, failing.features());

    Result counting = results.get(1);
    assertTrue(counting.failures().isEmpty());
    assertEquals(3, counting.features());
  }

  public static class FailingPriming extends ConnectorPriming {
    @Override
    public String name() {
      return "failing";
    }

    @Override
    protected void prime(Steps steps) {
      steps.run("throws", () -> {
        throw new IllegalStateException("expected");
      });
      steps.run("error", () -> {
        throw new NoClassDefFoundError("expected");
      });
      steps.run("after", () -> steps.addFeatures(1));
    }
  }

  public static class CountingPriming extends ConnectorPriming {
    @Override
    public String name() {
      return "counting";
    }

    @Override
    protected void prime(Steps steps) {
      steps.run("count", () -> {
        counted.incrementAndGet();
        steps.addFeatures(3);
      });
    }
  }
}
