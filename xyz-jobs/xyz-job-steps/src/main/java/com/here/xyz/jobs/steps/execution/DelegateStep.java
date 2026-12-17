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

package com.here.xyz.jobs.steps.execution;

import static com.here.xyz.jobs.RuntimeInfo.State.SUCCEEDED;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonView;
import com.here.xyz.jobs.RuntimeInfo;
import com.here.xyz.jobs.steps.Step;
import com.here.xyz.jobs.steps.StepExecution;
import com.here.xyz.jobs.steps.claims.Claim;
import com.here.xyz.jobs.steps.resources.Load;
import com.here.xyz.util.service.BaseHttpServerVerticle.ValidationException;
import java.util.List;

@JsonSubTypes({
    @JsonSubTypes.Type(value = JobInternalDelegateStep.class)
})
public class DelegateStep extends Step<DelegateStep> {
  @JsonView({Internal.class, Static.class})
  protected Step<?> delegate;
  @JsonIgnore
  protected Step<?> delegator;
  private RuntimeInfo status = new RuntimeInfo();

  //Only needed for deserialization purposes
  protected DelegateStep() {
    this.delegator = null;
    this.delegate = null;
  }

  public DelegateStep(Step delegate, Step delegator) {
    this(delegate, delegator, null);
  }

  protected DelegateStep(Step<?> delegate, Step<?> delegator, List<OutputSet> outputSets) {
    if (delegate instanceof DelegateStep transitiveDelegate && !(delegate instanceof JobInternalDelegateStep))
      delegate = unwrapDelegate(transitiveDelegate);

    this.delegator = delegator;
    this.delegate = delegate;
    setInputSets(delegator.getInputSets());
    setOutputMetadata(delegator.getOutputMetadata());

    /*
    Create the delegating output-sets by copying them from the delegate step but keep the visibility
    of each counterpart of the compiled (new) step.
    NOTE: Only output-sets that are present on the compiled (new) step will be copied from the old one.
    The old step might contain further output-sets that won't be referenced.
     */
    setOutputSetGroup(delegator.getOutputSetGroup());
    setOutputSets(outputSets != null ? outputSets : delegator.getOutputSets().stream().map(compiledOutputSet -> {
      OutputSet delegateOutputSet = this.delegate.getOutputSets().stream().filter(outputSet -> outputSet.name.equals(compiledOutputSet.name)).findFirst().orElse(null);
      //TODO: Remove this hotfix once the hotfix regarding FINALIZATION_MARKER in TaskedSpaceBasedStep is removed
      if (delegateOutputSet == null)
        return compiledOutputSet;
      return new OutputSet(delegateOutputSet, this.delegate.getJobId(), compiledOutputSet.visibility);
    }).toList(), true);
  }

  private Step unwrapDelegate(DelegateStep delegate) {
    return delegate.getDelegate() instanceof DelegateStep transitiveDelegate && !(delegate.getDelegate() instanceof JobInternalDelegateStep)
        ? unwrapDelegate(transitiveDelegate)
        : delegate.getDelegate();
  }

  public Step<?> getDelegate() {
    return delegate;
  }

  public Step<?> getDelegator() {
    return delegator;
  }

  @Override
  public String getJobId() {
    if (getDelegator() == null)
      return super.getJobId();
    return getDelegator().getJobId();
  }

  @Override
  public String getId() {
    if (getDelegator() == null)
      return super.getId();
    return getDelegator().getId();
  }

  @Override
  public RuntimeInfo getStatus() {
    if (status.getState() != SUCCEEDED)
      status.setState(SUCCEEDED);
    return status;
  }

  @Override
  public List<Claim> declareClaims() {
    //Reuses the outputs of a step of another job and accesses no resource itself
    return List.of();
  }

  @Override
  public List<Load> getNeededResources() {
    return List.of();
  }

  @Override
  public int getTimeoutSeconds() {
    return 0;
  }

  @Override
  public int getEstimatedExecutionSeconds() {
    return 0;
  }

  @Override
  public String getDescription() {
    return "A pseudo step that just delegates outputs of a Step of another StepGraph into this StepGraph";
  }

  @Override
  public void execute(boolean resume) throws Exception {
    throw new IllegalAccessException("This method should never be called");
  }

  @Override
  public void cancel() throws Exception {
    throw new IllegalAccessException("This method should never be called");
  }

  @Override
  public boolean validate() throws ValidationException {
    return true;
  }

  @Override
  public boolean isEquivalentTo(StepExecution other) {
    return getDelegate().isEquivalentTo(other);
  }
}
