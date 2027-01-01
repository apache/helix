package org.apache.helix.task;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;

import org.apache.helix.HelixException;
import org.apache.helix.controller.dataproviders.WorkflowControllerDataProvider;
import org.apache.helix.controller.stages.CurrentStateOutput;
import org.apache.helix.model.IdealState;
import org.apache.helix.task.assigner.TaskAssignResult;
import org.apache.helix.task.beans.JobBean;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.Test;

public class TestCustomTaskAssignmentCalculator {
  @Test
  public void testCalculatorCopiesAndValidatesNestedPartitions() {
    SortedSet<Integer> partitions = new TreeSet<>(Arrays.asList(1, 2));
    Map<String, SortedSet<Integer>> assignments = new HashMap<>();
    assignments.put("instance", Collections.unmodifiableSortedSet(partitions));
    Map<String, SortedSet<Integer>> copy = AbstractTaskDispatcher.copyTaskAssignments(assignments);
    copy.get("instance").remove(1);
    Assert.assertTrue(partitions.contains(1));

    assignments.put("instance", null);
    try {
      TaskAssignmentCalculator.callCalculator(() -> AbstractTaskDispatcher.copyTaskAssignments(assignments));
      Assert.fail("Expected null partition set to fail");
    } catch (TaskAssignmentCalculator.CalculatorException expected) {
      Assert.assertEquals(expected.getCause().getMessage(),
          "getTaskAssignment returned null partition set for instance instance");
    }
    assignments.clear();
    assignments.put(null, Collections.emptySortedSet());
    try {
      TaskAssignmentCalculator.callCalculator(() -> AbstractTaskDispatcher.copyTaskAssignments(assignments));
      Assert.fail("Expected null instance to fail");
    } catch (TaskAssignmentCalculator.CalculatorException expected) {
      Assert.assertEquals(expected.getCause().getMessage(),
          "getTaskAssignment returned null instance");
    }
    SortedSet<Integer> nullable = new TreeSet<>(java.util.Comparator.nullsFirst(Integer::compareTo));
    nullable.add(null);
    assignments.put("instance", nullable);
    try {
      TaskAssignmentCalculator.callCalculator(() -> AbstractTaskDispatcher.copyTaskAssignments(assignments));
      Assert.fail("Expected null partition to fail");
    } catch (TaskAssignmentCalculator.CalculatorException expected) {
      Assert.assertTrue(expected.getCause() instanceof NullPointerException);
    }
  }

  @Test
  public void testBuiltInCalculatorFailureIsRetriedWithoutFailingJob() {
    JobConfig job = newJob().build();
    JobContext jobContext = new JobContext(new ZNRecord("job"));
    WorkflowContext workflowContext = new WorkflowContext(new ZNRecord("workflow"));
    workflowContext.setWorkflowState(TaskState.IN_PROGRESS);
    workflowContext.setJobState("job", TaskState.IN_PROGRESS);
    WorkflowConfig workflow = Mockito.mock(WorkflowConfig.class);
    Mockito.when(workflow.getTargetState()).thenReturn(TargetState.START);
    Mockito.when(workflow.isAllowOverlapJobAssignment()).thenReturn(true);
    WorkflowControllerDataProvider cache = Mockito.mock(WorkflowControllerDataProvider.class);
    Mockito.when(cache.getJobConfig("job")).thenReturn(job);
    Mockito.when(cache.getWorkflowConfig(job.getWorkflow())).thenReturn(workflow);
    Mockito.when(cache.getJobContext("job")).thenReturn(jobContext);
    Mockito.when(cache.getEnabledLiveInstances()).thenReturn(Collections.emptySet());
    TaskAssignmentCalculator calculator = Mockito.mock(TaskAssignmentCalculator.class);
    Mockito.when(calculator.getAllTaskPartitions(Mockito.any(), Mockito.any(), Mockito.any(),
        Mockito.any(), Mockito.any())).thenThrow(new IllegalStateException("temporary"));
    JobDispatcher dispatcher = new JobDispatcher() {
      @Override
      TaskAssignmentCalculator getAssignmentCalculator(JobConfig config,
          WorkflowControllerDataProvider provider) {
        return calculator;
      }
      @Override
      protected void scheduleRebalanceForTimeout(String resource, long start, long timeout) {
      }
    };
    dispatcher.updateCache(cache);
    for (int i = 0; i < 2; i++) {
      try {
        dispatcher.processJobStatusUpdateAndAssignment("job", new CurrentStateOutput(), workflowContext);
        Assert.fail("Expected built-in calculator failure to propagate");
      } catch (TaskAssignmentCalculator.CalculatorException expected) {
        Assert.assertEquals(expected.getCause().getMessage(), "temporary");
      }
      Assert.assertEquals(workflowContext.getJobState("job"), TaskState.IN_PROGRESS);
      Assert.assertNull(jobContext.getInfo());
    }
    Mockito.verify(calculator, Mockito.times(2)).getAllTaskPartitions(Mockito.any(), Mockito.any(),
        Mockito.any(), Mockito.any(), Mockito.any());
  }

  @Test
  public void testCalculatorGuardHandlesInvalidResultsAndStackOverflow() {
    try {
      TaskAssignmentCalculator.callCalculator(
          () -> TaskAssignmentCalculator.requireResult(null, "getTaskAssignment"));
      Assert.fail("Expected invalid result to fail");
    } catch (TaskAssignmentCalculator.CalculatorException e) {
      Assert.assertEquals(e.getCause().getMessage(), "getTaskAssignment returned null");
    }
    try {
      TaskAssignmentCalculator.callCalculator(() -> { throw new StackOverflowError("recursive"); });
      Assert.fail("Expected calculator failure");
    } catch (TaskAssignmentCalculator.CalculatorException e) {
      Assert.assertTrue(e.getCause() instanceof StackOverflowError);
    }
    try {
      TaskAssignmentCalculator.callCalculator(() -> { throw new InternalError("fatal"); });
      Assert.fail("Expected fatal error");
    } catch (InternalError expected) {
      Assert.assertEquals(expected.getMessage(), "fatal");
    }
  }

  @Test
  public void testDefaultCalculatorsUseGuardWithoutCustomConfiguration() {
    JobConfig generic = newJob().build();
    JobConfig targeted = new JobConfig.Builder().setWorkflow("workflow").setCommand("command")
        .setTargetResource("resource").build();
    for (JobConfig config : Arrays.asList(generic, targeted)) {
      Assert.assertNull(config.getTaskAssignmentCalculatorClassName());
      Assert.assertNotNull(TaskAssignmentCalculator.callCalculator(
          () -> JobDispatcher.createTaskAssignmentCalculator(config, new AssignableInstanceManager())));
    }
  }

  public static class BrokenCalculator extends CustomCalculator {
    static {
      if (Boolean.parseBoolean("true")) {
        throw new IllegalStateException("initialization failed");
      }
    }

    public BrokenCalculator(AssignableInstanceManager manager) {
      super(manager);
    }
  }

  @Test
  public void testCalculatorInitializationFailureIsReported() {
    JobConfig config = newJob().setTaskAssignmentCalculatorClassName(BrokenCalculator.class.getName()).build();
    try {
      JobDispatcher.createTaskAssignmentCalculator(config, new AssignableInstanceManager());
      Assert.fail("Expected calculator initialization to fail");
    } catch (HelixException expected) {
      Assert.assertNotNull(expected.getCause());
    }
  }

  @Test
  public void testTargetedRemovedPartitionsUseCalculatedPartitions() {
    JobConfig config = Mockito.mock(JobConfig.class);
    JobContext context = Mockito.mock(JobContext.class);
    Mockito.when(config.getTargetResource()).thenReturn("resource");
    Mockito.when(context.getPartitionSet()).thenReturn(new java.util.HashSet<>(Arrays.asList(0, 1)));
    TaskAssignmentCalculator calculator = new CustomCalculator(new AssignableInstanceManager());
    Assert.assertEquals(calculator.getRemovedPartitions(config, context, Collections.singleton(0)),
        Collections.singleton(1));
  }

  public static class CustomCalculator extends GenericTaskAssignmentCalculator {
    final AssignableInstanceManager manager;

    public CustomCalculator(AssignableInstanceManager manager) {
      this.manager = manager;
    }

    @Override
    public Map<String, SortedSet<Integer>> getTaskAssignment(CurrentStateOutput currentState,
        Collection<String> instances, JobConfig jobConfig, JobContext jobContext,
        WorkflowConfig workflowConfig, WorkflowContext workflowContext, Set<Integer> partitions,
        Map<String, IdealState> idealStates) {
      Map<String, SortedSet<Integer>> result = new HashMap<>();
      if (instances.isEmpty()) {
        return result;
      }
      for (int partition : partitions) {
        String taskId = jobContext.getTaskIdForPartition(partition);
        String preferred = jobConfig.getTaskConfig(taskId).getConfigMap().get("preferred");
        String instance = instances.contains(preferred) ? preferred : Collections.min(instances);
        String quotaType = TaskAssignmentCalculator.getQuotaType(workflowConfig, jobConfig);
        TaskAssignResult assignment = manager.tryAssign(instance, jobConfig.getTaskConfig(taskId), quotaType);
        if (assignment.isSuccessful()) {
          manager.assign(instance, assignment);
          result.computeIfAbsent(instance, key -> new TreeSet<>()).add(partition);
        }
      }
      return result;
    }
  }

  private JobConfig.Builder newJob() {
    return new JobConfig.Builder().setWorkflow("workflow").setCommand("command")
        .setNumberOfTasks(1);
  }

  @Test
  public void testCustomCalculatorIsPreservedAndInstantiated() {
    String className = CustomCalculator.class.getName();
    JobConfig config = newJob().setTaskAssignmentCalculatorClassName(className).build();
    Assert.assertEquals(config.getTaskAssignmentCalculatorClassName(), className);
    Assert.assertEquals(new JobConfig("copy", config).getTaskAssignmentCalculatorClassName(),
        className);

    JobConfig restored = JobConfig.Builder.fromMap(config.getResourceConfigMap())
        .addTaskConfigMap(config.getTaskConfigMap()).build();
    Assert.assertEquals(restored.getTaskAssignmentCalculatorClassName(), className);

    AssignableInstanceManager manager = new AssignableInstanceManager();
    TaskAssignmentCalculator calculator =
        JobDispatcher.createTaskAssignmentCalculator(restored, manager);
    Assert.assertTrue(calculator instanceof CustomCalculator);
    Assert.assertSame(((CustomCalculator) calculator).manager, manager);
  }

  @Test
  public void testCustomCalculatorCanPreferAnInstanceAndFallBack() {
    Map<String, String> taskProperties = new HashMap<>();
    taskProperties.put("preferred", "instance-2");
    TaskConfig task = new TaskConfig("command", taskProperties, "task", null);
    JobConfig config = newJob().addTaskConfigs(Collections.singletonList(task))
        .setJobType("job-type")
        .setTaskAssignmentCalculatorClassName(CustomCalculator.class.getName()).build();
    JobContext context = new JobContext(new ZNRecord("job"));
    context.setTaskIdForPartition(0, "task");
    AssignableInstanceManager manager = Mockito.mock(AssignableInstanceManager.class);
    TaskAssignResult assignment = Mockito.mock(TaskAssignResult.class);
    Mockito.when(assignment.isSuccessful()).thenReturn(true);
    Mockito.when(manager.tryAssign(Mockito.anyString(), Mockito.any(), Mockito.anyString())).thenReturn(assignment);
    WorkflowConfig workflow = Mockito.mock(WorkflowConfig.class);
    Mockito.when(workflow.getWorkflowType()).thenReturn("workflow-type");
    TaskAssignmentCalculator calculator = JobDispatcher.createTaskAssignmentCalculator(config, manager);
    Set<Integer> partitions = Collections.singleton(0);
    Map<String, SortedSet<Integer>> preferred = calculator.getTaskAssignment(null,
        Arrays.asList("instance-1", "instance-2"), config, context, workflow, null, partitions, null);
    Assert.assertEquals(preferred.get("instance-2"), new TreeSet<>(partitions));
    Map<String, SortedSet<Integer>> fallback = calculator.getTaskAssignment(null,
        Collections.singletonList("instance-1"), config, context, workflow, null, partitions, null);
    Assert.assertEquals(fallback.get("instance-1"), new TreeSet<>(partitions));
    Assert.assertTrue(calculator.getTaskAssignment(null, Collections.emptyList(), config, context,
        null, null, partitions, null).isEmpty());
    Mockito.verify(manager, Mockito.times(2)).tryAssign(Mockito.anyString(),
        Mockito.any(TaskConfig.class), Mockito.eq("workflow-type"));
  }

  @Test
  public void testDefaultCalculatorsRemainUnchanged() {
    JobConfig generic = newJob().build();
    JobConfig targeted = new JobConfig.Builder().setWorkflow("workflow").setCommand("command")
        .setTargetResource("resource").build();
    Assert.assertNull(generic.getTaskAssignmentCalculatorClassName());
    Assert.assertTrue(JobDispatcher.createTaskAssignmentCalculator(generic,
        new AssignableInstanceManager()) instanceof ThreadCountBasedTaskAssignmentCalculator);
    Assert.assertTrue(JobDispatcher.createTaskAssignmentCalculator(targeted,
        new AssignableInstanceManager()) instanceof FixedTargetTaskAssignmentCalculator);
  }

  @Test
  public void testYamlBeanConfiguration() {
    JobBean bean = new JobBean();
    bean.command = "command";
    bean.numberOfTasks = 1;
    bean.taskAssignmentCalculatorClassName = CustomCalculator.class.getName();
    JobConfig config = JobConfig.Builder.from(bean).setWorkflow("workflow").build();
    Assert.assertEquals(config.getTaskAssignmentCalculatorClassName(),
        CustomCalculator.class.getName());
  }

  @Test(expectedExceptions = IllegalArgumentException.class)
  public void testBlankClassNameIsRejected() {
    newJob().setTaskAssignmentCalculatorClassName("  ").build();
  }

  @Test(expectedExceptions = HelixException.class)
  public void testUnknownClassIsReported() {
    JobConfig config = newJob().setTaskAssignmentCalculatorClassName("missing.Calculator").build();
    JobDispatcher.createTaskAssignmentCalculator(config, new AssignableInstanceManager());
  }

  @Test(expectedExceptions = HelixException.class)
  public void testInvalidClassIsReported() {
    JobConfig config = newJob().setTaskAssignmentCalculatorClassName(String.class.getName()).build();
    JobDispatcher.createTaskAssignmentCalculator(config, new AssignableInstanceManager());
  }

  @Test(expectedExceptions = HelixException.class)
  public void testMissingConstructorIsReported() {
    JobConfig config = newJob().setTaskAssignmentCalculatorClassName(
        GenericTaskAssignmentCalculator.class.getName()).build();
    JobDispatcher.createTaskAssignmentCalculator(config, new AssignableInstanceManager());
  }
}
