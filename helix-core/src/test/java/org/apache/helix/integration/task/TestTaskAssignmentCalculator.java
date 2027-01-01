package org.apache.helix.integration.task;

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

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.apache.helix.HelixManagerFactory;
import org.apache.helix.InstanceType;
import org.apache.helix.TestHelper;
import org.apache.helix.controller.stages.CurrentStateOutput;
import org.apache.helix.integration.manager.ClusterControllerManager;
import org.apache.helix.integration.manager.MockParticipantManager;
import org.apache.helix.model.IdealState;
import org.apache.helix.participant.StateMachineEngine;
import org.apache.helix.task.AssignableInstanceManager;
import org.apache.helix.task.JobConfig;
import org.apache.helix.task.JobContext;
import org.apache.helix.task.Task;
import org.apache.helix.task.TaskCallbackContext;
import org.apache.helix.task.TaskConfig;
import org.apache.helix.task.TaskDriver;
import org.apache.helix.task.TaskFactory;
import org.apache.helix.task.TaskPartitionState;
import org.apache.helix.task.TaskResult;
import org.apache.helix.task.TaskState;
import org.apache.helix.task.TaskStateModelFactory;
import org.apache.helix.task.TaskUtil;
import org.apache.helix.task.ThreadCountBasedTaskAssignmentCalculator;
import org.apache.helix.task.Workflow;
import org.apache.helix.task.WorkflowConfig;
import org.apache.helix.task.WorkflowContext;
import org.apache.helix.task.assigner.ThreadCountBasedTaskAssigner;
import org.testng.Assert;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;
import org.testng.collections.Sets;

/**
 * This class tests basic job and test assignment/scheduling functionality of
 * TaskAssignmentCalculators.
 */
public class TestTaskAssignmentCalculator extends TaskTestBase {
  private static volatile CountDownLatch blockingTaskStarted;
  private static volatile CountDownLatch blockingTaskCancelled;
  private static volatile CountDownLatch factoryEntered;
  private static volatile CountDownLatch releaseFactory;
  private static volatile AtomicInteger blockingTaskRuns;
  private static volatile AtomicInteger blockingTaskCancels;

  public static class FailingAfterStartCalculator extends ThreadCountBasedTaskAssignmentCalculator {
    static final AtomicBoolean FAIL_ASSIGNMENT = new AtomicBoolean();

    public FailingAfterStartCalculator(AssignableInstanceManager manager) {
      super(new ThreadCountBasedTaskAssigner(), manager);
    }

    @Override
    public Map<String, SortedSet<Integer>> getTaskAssignment(CurrentStateOutput currentStateOutput,
        Collection<String> instances, JobConfig jobConfig, JobContext jobContext,
        WorkflowConfig workflowConfig, WorkflowContext workflowContext,
        Set<Integer> partitions, Map<String, IdealState> idealStates) {
      if (FAIL_ASSIGNMENT.get()) {
        throw new AssertionError("calculator failed while task was running");
      }
      return super.getTaskAssignment(currentStateOutput, instances, jobConfig, jobContext,
          workflowConfig, workflowContext, partitions, idealStates);
    }
  }

  private Set<String> _invokedClasses = Sets.newHashSet();
  private Map<String, Integer> _runCounts = new ConcurrentHashMap<>();

  private Map<String, String> _jobCommandMap;
  private boolean failTask;

  @BeforeClass
  public void beforeClass() throws Exception {
    _participants = new MockParticipantManager[_numNodes];

    // Setup cluster and instances
    _gSetupTool.addCluster(CLUSTER_NAME, true);
    for (int i = 0; i < _numNodes; i++) {
      String storageNodeName = PARTICIPANT_PREFIX + "_" + (_startPort + i);
      _gSetupTool.addInstanceToCluster(CLUSTER_NAME, storageNodeName);
    }

    // start dummy participants
    for (int i = 0; i < _numNodes; i++) {
      final String instanceName = PARTICIPANT_PREFIX + "_" + (_startPort + i);

      // Set task callbacks
      Map<String, TaskFactory> taskFactoryReg = new HashMap<>();

      taskFactoryReg.put("TaskOne", context -> new TaskOne(context, instanceName));
      taskFactoryReg.put("DelayedTask", context -> {
        factoryEntered.countDown();
        try {
          releaseFactory.await(20, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        return new Task() {
          public TaskResult run() {
            try {
              blockingTaskCancelled.await(20, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            return new TaskResult(TaskResult.Status.CANCELED, "cancelled");
          }
          public void cancel() {
            blockingTaskCancelled.countDown();
          }
        };
      });
      taskFactoryReg.put("BlockingTask", context -> new Task() {
        @Override
        public TaskResult run() {
          if (blockingTaskRuns != null) {
            blockingTaskRuns.incrementAndGet();
          }
          blockingTaskStarted.countDown();
          boolean cancelled = false;
          try {
            cancelled = blockingTaskCancelled.await(30, TimeUnit.SECONDS);
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
          }
          return new TaskResult(cancelled ? TaskResult.Status.CANCELED : TaskResult.Status.COMPLETED,
              "done");
        }

        @Override
        public void cancel() {
          if (blockingTaskCancels != null) {
            blockingTaskCancels.incrementAndGet();
          }
          blockingTaskCancelled.countDown();
        }
      });

      _participants[i] = new MockParticipantManager(ZK_ADDR, CLUSTER_NAME, instanceName);

      // Register a Task state model factory.
      StateMachineEngine stateMachine = _participants[i].getStateMachineEngine();
      stateMachine.registerStateModelFactory("Task",
          new TaskStateModelFactory(_participants[i], taskFactoryReg));
      _participants[i].syncStart();
    }

    // Start controller
    String controllerName = CONTROLLER_PREFIX + "_0";
    _controller = new ClusterControllerManager(ZK_ADDR, CLUSTER_NAME, controllerName);
    _controller.syncStart();

    // Start an admin connection
    _manager = HelixManagerFactory.getZKHelixManager(CLUSTER_NAME, "Admin",
        InstanceType.ADMINISTRATOR, ZK_ADDR);
    _manager.connect();
    _driver = new TaskDriver(_manager);

    _jobCommandMap = Maps.newHashMap();
  }

  /**
   * This test does NOT allow multiple jobs being assigned to an instance.
   * @throws InterruptedException
   */
  @Test
  public void testMultipleJobAssignment() throws InterruptedException {
    _runCounts.clear();
    failTask = false;
    String workflowName = TestHelper.getTestMethodName();
    Workflow.Builder workflowBuilder = new Workflow.Builder(workflowName);

    for (int i = 0; i < 20; i++) {
      List<TaskConfig> taskConfigs = Lists.newArrayListWithCapacity(1);
      taskConfigs.add(new TaskConfig("TaskOne", new HashMap<>()));
      JobConfig.Builder jobBuilder = new JobConfig.Builder().setCommand("DummyCommand")
          .addTaskConfigs(taskConfigs).setJobCommandConfigMap(_jobCommandMap);
      workflowBuilder.addJob("JOB" + i, jobBuilder);
    }

    _driver.start(workflowBuilder.build());
    _driver.pollForWorkflowState(workflowName, TaskState.COMPLETED);

    Assert.assertEquals(_runCounts.size(), 5);
  }

  /**
   * This test explicitly allows overlap job assignment.
   * @throws InterruptedException
   */
  @Test
  // This test does NOT allow multiple jobs being assigned to an instance.
  public void testMultipleJobAssignmentOverlapEnabled() throws InterruptedException {
    _runCounts.clear();
    failTask = false;
    String workflowName = TestHelper.getTestMethodName();
    Workflow.Builder workflowBuilder = new Workflow.Builder(workflowName);
    WorkflowConfig.Builder configBuilder = new WorkflowConfig.Builder(workflowName);
    configBuilder.setAllowOverlapJobAssignment(true);
    workflowBuilder.setWorkflowConfig(configBuilder.build());

    for (int i = 0; i < 40; i++) {
      List<TaskConfig> taskConfigs = Lists.newArrayListWithCapacity(1);
      taskConfigs.add(new TaskConfig("TaskOne", new HashMap<>()));
      JobConfig.Builder jobBuilder = new JobConfig.Builder().setCommand("DummyCommand")
          .addTaskConfigs(taskConfigs).setJobCommandConfigMap(_jobCommandMap);
      workflowBuilder.addJob("JOB" + i, jobBuilder);
    }

    _driver.start(workflowBuilder.build());
    _driver.pollForWorkflowState(workflowName, TaskState.COMPLETED);

    Assert.assertEquals(_runCounts.size(), 5);
  }

  @Test
  public void testMultipleTaskAssignment() throws InterruptedException {
    _runCounts.clear();
    failTask = false;
    String workflowName = TestHelper.getTestMethodName();
    Workflow.Builder workflowBuilder = new Workflow.Builder(workflowName);

    List<TaskConfig> taskConfigs = Lists.newArrayListWithCapacity(20);
    for (int i = 0; i < 20; i++) {
      Map<String, String> taskConfigMap = Maps.newHashMap();
      taskConfigs.add(new TaskConfig("TaskOne", taskConfigMap));
    }
    JobConfig.Builder jobBuilder = new JobConfig.Builder().setCommand("DummyCommand")
        .setJobCommandConfigMap(_jobCommandMap).addTaskConfigs(taskConfigs);

    workflowBuilder.addJob("JOB", jobBuilder);
    _driver.start(workflowBuilder.build());
    _driver.pollForWorkflowState(workflowName, TaskState.COMPLETED);

    Assert.assertEquals(_runCounts.size(), 5);
  }

  @Test
  public void testAbortTaskForWorkflowFail() throws InterruptedException {
    failTask = true;
    String workflowName = TestHelper.getTestMethodName();
    Workflow.Builder workflowBuilder = new Workflow.Builder(workflowName);

    for (int i = 0; i < 5; i++) {
      List<TaskConfig> taskConfigs = Lists.newArrayListWithCapacity(1);
      Map<String, String> taskConfigMap = Maps.newHashMap();
      taskConfigs.add(new TaskConfig("TaskOne", taskConfigMap));
      JobConfig.Builder jobBuilder = new JobConfig.Builder().setCommand("DummyCommand")
          .addTaskConfigs(taskConfigs).setJobCommandConfigMap(_jobCommandMap);
      workflowBuilder.addJob("JOB" + i, jobBuilder);
    }

    _driver.start(workflowBuilder.build());
    _driver.pollForWorkflowState(workflowName, TaskState.FAILED);

    int abortedTask = 0;
    for (TaskState jobState : _driver.getWorkflowContext(workflowName).getJobStates().values()) {
      if (jobState == TaskState.ABORTED) {
        abortedTask++;
      }
    }

    Assert.assertEquals(abortedTask, 4);
  }

  @Test
  public void testUnknownCustomCalculatorFailsJobAndPersistsReason() throws InterruptedException {
    String workflowName = TestHelper.getTestMethodName();
    String jobName = "JOB";
    List<TaskConfig> tasks = Lists.newArrayList(
        new TaskConfig("TaskOne", new HashMap<>()));
    JobConfig.Builder job = new JobConfig.Builder().setCommand("DummyCommand")
        .addTaskConfigs(tasks).setTaskAssignmentCalculatorClassName("missing.Calculator");
    Workflow.Builder workflow = new Workflow.Builder(workflowName).addJob(jobName, job);
    _driver.start(workflow.build());
    String namespacedJob = TaskUtil.getNamespacedJobName(workflowName, jobName);
    Assert.assertEquals(_driver.pollForJobState(workflowName, namespacedJob, TaskState.FAILED),
        TaskState.FAILED);
    Assert.assertNotNull(_driver.getJobContext(namespacedJob));
    Assert.assertTrue(
        _driver.getJobContext(namespacedJob).getInfo().contains("Cannot create task assignment calculator"));
  }

  @Test(timeOut = 90000)
  public void testCalculatorFailureWhileStartMessageIsPending() throws Exception {
    factoryEntered = new CountDownLatch(1);
    releaseFactory = new CountDownLatch(1);
    blockingTaskCancelled = new CountDownLatch(1);
    FailingAfterStartCalculator.FAIL_ASSIGNMENT.set(false);
    String workflow = TestHelper.getTestMethodName();
    JobConfig.Builder job = new JobConfig.Builder().setCommand("DelayedTask")
        .addTaskConfigs(Lists.newArrayList(new TaskConfig("DelayedTask", new HashMap<>())))
        .setTaskAssignmentCalculatorClassName(FailingAfterStartCalculator.class.getName());
    try {
      _driver.start(new Workflow.Builder(workflow).addJob("JOB", job).build());
      Assert.assertTrue(factoryEntered.await(30, TimeUnit.SECONDS));
      FailingAfterStartCalculator.FAIL_ASSIGNMENT.set(true);
      _driver.resume(workflow);
      String name = TaskUtil.getNamespacedJobName(workflow, "JOB");
      Assert.assertTrue(TestHelper.verify(() -> _driver.getWorkflowContext(workflow) != null
          && _driver.getWorkflowContext(workflow).getJobState(name) == TaskState.FAILING, 10000));
      releaseFactory.countDown();
      Assert.assertTrue(blockingTaskCancelled.await(15, TimeUnit.SECONDS));
      Assert.assertEquals(_driver.pollForJobState(workflow, name, TaskState.FAILED), TaskState.FAILED);
    } finally {
      releaseFactory.countDown();
      blockingTaskCancelled.countDown();
      FailingAfterStartCalculator.FAIL_ASSIGNMENT.set(false);
    }
  }

  @Test(timeOut = 90000)
  public void testCalculatorFailureDoesNotRestartRunningTask() throws Exception {
    factoryEntered = new CountDownLatch(1);
    releaseFactory = new CountDownLatch(1);
    blockingTaskStarted = new CountDownLatch(1);
    blockingTaskCancelled = new CountDownLatch(1);
    blockingTaskRuns = new AtomicInteger();
    blockingTaskCancels = new AtomicInteger();
    FailingAfterStartCalculator.FAIL_ASSIGNMENT.set(false);
    String workflow = TestHelper.getTestMethodName();
    JobConfig.Builder job = new JobConfig.Builder().setCommand("BlockingTask")
        .addTaskConfigs(Lists.newArrayList(
            new TaskConfig("BlockingTask", new HashMap<>()),
            new TaskConfig("DelayedTask", new HashMap<>()))).setMaxAttemptsPerTask(1)
        .setTaskAssignmentCalculatorClassName(FailingAfterStartCalculator.class.getName());
    try {
      _driver.start(new Workflow.Builder(workflow).addJob("JOB", job).build());
      Assert.assertTrue(blockingTaskStarted.await(30, TimeUnit.SECONDS));
      Assert.assertTrue(factoryEntered.await(30, TimeUnit.SECONDS));
      String name = TaskUtil.getNamespacedJobName(workflow, "JOB");
      Assert.assertTrue(TestHelper.verify(() -> {
        JobContext context = _driver.getJobContext(name);
        return context != null && context.getPartitionSet().stream()
            .anyMatch(partition -> context.getPartitionState(partition) == TaskPartitionState.RUNNING);
      }, 10000), "a task must be recorded as RUNNING before calculator failure");
      FailingAfterStartCalculator.FAIL_ASSIGNMENT.set(true);
      _driver.resume(workflow);
      Assert.assertTrue(TestHelper.verify(() -> _driver.getWorkflowContext(workflow) != null
          && _driver.getWorkflowContext(workflow).getJobState(name) == TaskState.FAILING, 10000));
      releaseFactory.countDown();
      Assert.assertEquals(_driver.pollForJobState(workflow, name, TaskState.FAILED), TaskState.FAILED);
      Assert.assertEquals(blockingTaskRuns.get(), 1);
      Assert.assertEquals(blockingTaskCancels.get(), 1);
    } finally {
      releaseFactory.countDown();
      blockingTaskCancelled.countDown();
      FailingAfterStartCalculator.FAIL_ASSIGNMENT.set(false);
      blockingTaskRuns = null;
      blockingTaskCancels = null;
    }
  }

  @Test(timeOut = 90000)
  public void testCustomCalculatorFailureDropsRunningTask() throws Exception {
    blockingTaskStarted = new CountDownLatch(1);
    blockingTaskCancelled = new CountDownLatch(1);
    FailingAfterStartCalculator.FAIL_ASSIGNMENT.set(false);
    String workflowName = TestHelper.getTestMethodName();
    String jobName = "JOB";
    JobConfig.Builder job = new JobConfig.Builder().setCommand("BlockingTask")
        .addTaskConfigs(Lists.newArrayList(new TaskConfig("BlockingTask", new HashMap<>())))
        .setTaskAssignmentCalculatorClassName(FailingAfterStartCalculator.class.getName());
    _driver.start(new Workflow.Builder(workflowName).addJob(jobName, job).build());
    try {
      Assert.assertTrue(blockingTaskStarted.await(30, TimeUnit.SECONDS));
      String namespacedJob = TaskUtil.getNamespacedJobName(workflowName, jobName);
      Assert.assertTrue(TestHelper.verify(
          () -> _driver.getJobContext(namespacedJob) != null
              && _driver.getJobContext(namespacedJob).getPartitionState(0)
                  == TaskPartitionState.RUNNING,
          10_000));
      FailingAfterStartCalculator.FAIL_ASSIGNMENT.set(true);
      _driver.resume(workflowName);
      Assert.assertEquals(_driver.pollForJobState(workflowName, namespacedJob, TaskState.FAILED),
          TaskState.FAILED);
      Assert.assertTrue(blockingTaskCancelled.await(10, TimeUnit.SECONDS),
          "failed custom calculator should drop and cancel the running task");
    } finally {
      FailingAfterStartCalculator.FAIL_ASSIGNMENT.set(false);
      blockingTaskCancelled.countDown();
    }
  }

  private class TaskOne extends MockTask {
    private final String _instanceName;

    TaskOne(TaskCallbackContext context, String instanceName) {
      super(context);

      // Initialize the count for this instance if not already done
      if (!_runCounts.containsKey(instanceName)) {
        _runCounts.put(instanceName, 0);
      }
      _instanceName = instanceName;
    }

    @Override
    public TaskResult run() {
      _invokedClasses.add(getClass().getName());
      _runCounts.put(_instanceName, _runCounts.get(_instanceName) + 1);
      if (failTask) {
        return new TaskResult(TaskResult.Status.FAILED, "");
      }
      return new TaskResult(TaskResult.Status.COMPLETED, "");
    }
  }
}
