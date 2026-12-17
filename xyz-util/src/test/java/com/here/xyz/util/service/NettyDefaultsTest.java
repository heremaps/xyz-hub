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

package com.here.xyz.util.service;

import static com.here.xyz.util.service.NettyDefaults.ALLOCATOR_TYPE_PROPERTY;
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class NettyDefaultsTest {

  private String originalValue;

  @BeforeEach
  void saveProperty() {
    originalValue = System.getProperty(ALLOCATOR_TYPE_PROPERTY);
  }

  @AfterEach
  void restoreProperty() {
    if (originalValue == null)
      System.clearProperty(ALLOCATOR_TYPE_PROPERTY);
    else
      System.setProperty(ALLOCATOR_TYPE_PROPERTY, originalValue);
  }

  @Test
  void setsPooledWhenAbsent() {
    System.clearProperty(ALLOCATOR_TYPE_PROPERTY);
    NettyDefaults.keepPooledAllocator();
    assertEquals("pooled", System.getProperty(ALLOCATOR_TYPE_PROPERTY));
  }

  @Test
  void keepsOperatorValue() {
    System.setProperty(ALLOCATOR_TYPE_PROPERTY, "unpooled");
    NettyDefaults.keepPooledAllocator();
    assertEquals("unpooled", System.getProperty(ALLOCATOR_TYPE_PROPERTY));
  }
}
