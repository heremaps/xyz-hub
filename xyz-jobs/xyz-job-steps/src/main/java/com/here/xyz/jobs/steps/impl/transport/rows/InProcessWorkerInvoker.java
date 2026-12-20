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

package com.here.xyz.jobs.steps.impl.transport.rows;

import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Runs the worker in the same JVM, on a thread pool, for tests and local runs. The worker it runs chains through this invoker as
 * well.
 */
public class InProcessWorkerInvoker implements WorkerInvoker, AutoCloseable {
  public static final String FUNCTION_ARN = "arn:aws:lambda:us-east-1:000000000000:function:job-step-row-worker";
  private static final Logger logger = LogManager.getLogger();
  private final ExecutorService executor;
  private final RowConversionWorker worker;
  private final AtomicInteger running = new AtomicInteger();
  private final AtomicInteger invocations = new AtomicInteger();

  public InProcessWorkerInvoker(RowConversionStorage storage, LongSupplier clock, int threads) {
    this(storage, clock, threads, Thread::sleep);
  }

  /**
   * @param sleeper The waits of the worker before it retries a part
   */
  InProcessWorkerInvoker(RowConversionStorage storage, LongSupplier clock, int threads, RowConversionWorker.Sleeper sleeper) {
    executor = Executors.newFixedThreadPool(threads, runnable -> {
      Thread thread = new Thread(runnable, "row-conversion-worker");
      thread.setDaemon(true);
      return thread;
    });
    worker = new RowConversionWorker(storage, this, clock, sleeper);
  }

  @Override
  public void invoke(String functionArn, byte[] payload) {
    invocations.incrementAndGet();
    running.incrementAndGet();
    executor.execute(() -> {
      try {
        worker.handle(payload, FUNCTION_ARN, UUID.randomUUID().toString());
      }
      catch (Exception e) {
        logger.error("The in-process worker failed", e);
      }
      finally {
        running.decrementAndGet();
      }
    });
  }

  /**
   * @return The number of invocations so far
   */
  public int invocations() {
    return invocations.get();
  }

  /**
   * Waits until no run is running or queued.
   *
   * @return false if the timeout passed first
   */
  public boolean awaitIdle(long timeoutMillis) throws InterruptedException {
    long deadline = System.currentTimeMillis() + timeoutMillis;
    while (running.get() > 0) {
      if (System.currentTimeMillis() > deadline)
        return false;
      Thread.sleep(20);
    }
    return true;
  }

  @Override
  public void close() throws InterruptedException {
    executor.shutdownNow();
    executor.awaitTermination(10, TimeUnit.SECONDS);
  }
}
