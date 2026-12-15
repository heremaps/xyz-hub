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

import io.netty.buffer.ByteBufAllocator;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

public class NettyDefaults {

  private static final Logger logger = LogManager.getLogger();
  static final String ALLOCATOR_TYPE_PROPERTY = "io.netty.allocator.type";
  private static final AtomicBoolean allocatorLogged = new AtomicBoolean();

  private NettyDefaults() {}

  /**
   * Keeps the pooled ByteBuf allocator of Netty 4.1 as default (Netty 4.2 defaults to the adaptive allocator).
   * A value set by the operator (-Dio.netty.allocator.type=...) is kept.
   * Must be called before Netty creates its default allocator, i.e. before the first Netty / Vert.x object is created.
   */
  public static void keepPooledAllocator() {
    if (System.getProperty(ALLOCATOR_TYPE_PROPERTY) == null)
      System.setProperty(ALLOCATOR_TYPE_PROPERTY, "pooled");

    if (allocatorLogged.compareAndSet(false, true))
      logger.info("Netty default ByteBuf allocator: {}", ByteBufAllocator.DEFAULT.getClass().getName());
  }
}
