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

package com.here.xyz.jobs.steps.claims;

import com.here.xyz.jobs.steps.Step;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Decides whether a claim declaration counts. A declaration counts only if the exact runtime class declares the method itself.
 * A subclass of a declaring class, which does not override the method, is undeclared, because its behavior may differ from the one
 * the inherited declaration describes.
 */
public final class ClaimDeclarations {
  private static final Map<Signature, Boolean> DECLARED = new ConcurrentHashMap<>();

  private ClaimDeclarations() {}

  /**
   * @return Whether the provided class itself declares a method with the provided name and exactly the provided parameter types,
   *  ignoring bridge and synthetic methods
   */
  public static boolean declaresItself(Class<?> type, String methodName, Class<?>... parameterTypes) {
    return DECLARED.computeIfAbsent(new Signature(type, methodName, List.of(parameterTypes)), ClaimDeclarations::lookUp);
  }

  /**
   * @return Whether the exact class of the provided step declares {@link Step#declareClaims()} itself
   */
  public static boolean isDeclared(Step<?> step) {
    return step != null && declaresItself(step.getClass(), "declareClaims");
  }

  private static boolean lookUp(Signature signature) {
    Class<?>[] parameterTypes = signature.parameterTypes().toArray(new Class<?>[0]);
    for (Method method : signature.type().getDeclaredMethods())
      if (!method.isBridge() && !method.isSynthetic() && method.getName().equals(signature.methodName())
          && Arrays.equals(method.getParameterTypes(), parameterTypes))
        return true;
    return false;
  }

  private record Signature(Class<?> type, String methodName, List<Class<?>> parameterTypes) {}
}
