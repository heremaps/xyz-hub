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

import com.here.xyz.jobs.RuntimeInfo;
import com.here.xyz.jobs.steps.inputs.Input;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Runs a {@link ConvertGeoJsonToRows} as the framework does, without the step Lambda and Step Functions: {@code execute()} once,
 * then the evaluation of each {@code STATE_CHECK} in an interval, until the step is no longer running.
 */
public class ConvertGeoJsonToRowsDriver {

  /**
   * The step with its storage, worker invoker, clock, inputs and heartbeat given by the test.
   */
  public static class TestStep extends ConvertGeoJsonToRows {
    final RowConversionStorage testStorage;
    volatile WorkerInvoker invoker;
    final String bucket;
    volatile LongSupplier clock = System::currentTimeMillis;
    volatile Supplier<List<Input>> inputs = List::of;
    volatile boolean userInputsExpected;
    volatile boolean taskActive = true;
    volatile Runnable onRefusedHeartbeat = () -> {};
    final AtomicInteger heartbeats = new AtomicInteger();

    public TestStep(RowConversionStorage storage, WorkerInvoker invoker, String bucket) {
      this.testStorage = storage;
      this.invoker = invoker;
      this.bucket = bucket;
    }

    @Override
    protected RowConversionStorage storage() {
      return testStorage;
    }

    @Override
    protected WorkerInvoker workerInvoker() {
      return invoker;
    }

    @Override
    protected String workerArn() {
      return InProcessWorkerInvoker.FUNCTION_ARN;
    }

    @Override
    protected long now() {
      return clock.getAsLong();
    }

    @Override
    protected String jobsBucket() {
      return bucket;
    }

    @Override
    protected boolean isTaskActiveInSfn() {
      heartbeats.incrementAndGet();
      if (!taskActive)
        onRefusedHeartbeat.run();
      return taskActive;
    }

    @Override
    protected List<Input> loadInputs(Class<? extends Input>... inputTypes) {
      return inputs.get();
    }

    @Override
    protected boolean isUserInputsExpected() {
      return userInputsExpected;
    }

    /**
     * One evaluation, as on a {@code STATE_CHECK}.
     *
     * @return The state, {@code RUNNING}, {@code SUCCEEDED} or {@code FAILED}
     */
    public String evaluate() {
      onStateCheck();
      return getExecutionState().name();
    }

    /**
     * @return Whether an evaluation throws the exception for an unknown state, which makes the framework send no heartbeat
     */
    public boolean evaluationIsUnknown() {
      try {
        onStateCheck();
        return false;
      }
      catch (UnknownStateException e) {
        return true;
      }
    }

    /**
     * @return The plain loadConversionInputs() of the step
     */
    public List<RowConversionPlan.Input> conversionInputs() {
      return loadConversionInputs();
    }
  }

  public record Outcome(String state, RuntimeInfo status) {}

  /**
   * Runs {@code execute(resume)} once, then evaluates every {@code intervalMillis} until the state is final.
   *
   * @throws AssertionError If the state is not final after {@code timeoutMillis}
   */
  public static Outcome run(TestStep step, boolean resume, long intervalMillis, long timeoutMillis) throws Exception {
    step.execute(resume);
    return evaluateUntilFinal(step, intervalMillis, timeoutMillis);
  }

  public static Outcome evaluateUntilFinal(TestStep step, long intervalMillis, long timeoutMillis) throws Exception {
    long deadline = System.currentTimeMillis() + timeoutMillis;
    while (System.currentTimeMillis() < deadline) {
      Thread.sleep(intervalMillis);
      String state = step.evaluate();
      if (!"RUNNING".equals(state))
        return new Outcome(state, step.getStatus());
    }
    throw new AssertionError("The conversion did not end within " + timeoutMillis + " ms.");
  }
}
