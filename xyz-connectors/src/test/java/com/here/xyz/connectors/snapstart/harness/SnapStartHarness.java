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

package com.here.xyz.connectors.snapstart.harness;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.amazonaws.services.lambda.runtime.RequestStreamHandler;
import com.here.xyz.util.service.aws.lambda.SimulatedContext;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

/**
 * Initializes a Lambda jar like Lambda SnapStart does, in a fresh JVM: it loads the handler class and creates the handler, runs the
 * CRaC hooks registered meanwhile like a checkpoint and a restore (without a snapshot), and then sends event files through the
 * handler, with the time of each step. The hooks run through {@code org.crac} with the CRaC implementation of this package, so this
 * is the path of the jar's {@code SnapStartPriming} on Lambda: the registration by the handler class and the
 * {@code beforeCheckpoint} call.
 * <pre>
 * jar cf /tmp/snapstart-harness.jar -C xyz-connectors/target/test-classes com/here/xyz/connectors/snapstart/harness
 * AWS_LAMBDA_INITIALIZATION_TYPE=snap-start java -XX:TieredStopAtLevel=1 -XX:+UseSerialGC \
 *   -Dorg.crac.Core.Compat=com.here.xyz.connectors.snapstart.harness -cp &lt;lambda jar&gt;:/tmp/snapstart-harness.jar \
 *   com.here.xyz.connectors.snapstart.harness.SnapStartHarness &lt;handler class&gt; [event.json ...]
 * </pre>
 * Without {@code AWS_LAMBDA_INITIALIZATION_TYPE=snap-start} the handler registers nothing, like an on-demand initialization: the
 * cold mode. Only the classes of this package belong on the class path, not the other test classes. On macOS,
 * {@code sandbox-exec -p '(version 1)(allow default)(deny network*)'} before {@code java} shows that the priming needs no network.
 */
public final class SnapStartHarness {
  private SnapStartHarness() {}

  public static void main(String[] args) throws Exception {
    long start = System.nanoTime();
    //Lambda loads the handler class and creates the handler while it initializes the function
    RequestStreamHandler handler = (RequestStreamHandler) Class.forName(args[0]).getDeclaredConstructor().newInstance();
    long initialized = System.nanoTime();
    int hooks = Core.registered();
    if (hooks > 0)
      org.crac.Core.checkpointRestore();
    long restored = System.nanoTime();
    System.out.println("snapstart-harness handler=" + args[0] + " hooks=" + hooks + " initMs=" + ms(start, initialized)
        + " checkpointMs=" + ms(initialized, restored));
    for (int i = 1; i < args.length; i++) {
      byte[] event = Files.readAllBytes(Path.of(args[i]));
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      long requestStart = System.nanoTime();
      handler.handleRequest(new ByteArrayInputStream(event), out, new SimulatedContext("snapstart-harness", Map.of()));
      long requestEnd = System.nanoTime();
      String response = out.toString(UTF_8);
      System.out.println("snapstart-harness request=" + i + " event=" + Path.of(args[i]).getFileName() + " ms="
          + ms(requestStart, requestEnd) + " bytes=" + out.size() + " response="
          + response.substring(0, Math.min(100, response.length())).replace('\n', ' '));
    }
    System.exit(0);
  }

  private static long ms(long fromNanos, long toNanos) {
    return (toNanos - fromNanos) / 1_000_000;
  }
}
