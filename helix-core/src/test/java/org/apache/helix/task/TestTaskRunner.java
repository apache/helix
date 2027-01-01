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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixException;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.model.CurrentState;
import org.apache.helix.model.LiveInstance;
import org.apache.helix.zookeeper.zkclient.exception.ZkInterruptedException;
import org.mockito.ArgumentCaptor;
import org.testng.Assert;
import org.testng.annotations.Test;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class TestTaskRunner {
  private static final String SESSION_ID = "1a2b3c";
  private static final String NEW_SESSION_ID = "2b3c4d";

  @Test(timeOut = 5000)
  public void testTimeoutCancelsRunningTask() throws Exception {
    HelixManager manager = mock(HelixManager.class);
    when(manager.getSessionId()).thenReturn(SESSION_ID);
    HelixDataAccessor accessor = mockAccessor(SESSION_ID);
    when(manager.getHelixDataAccessor()).thenReturn(accessor);
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch cancelled = new CountDownLatch(1);
    Task task = new Task() {
      public TaskResult run() {
        started.countDown();
        try {
          cancelled.await();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        return new TaskResult(TaskResult.Status.CANCELED, "cancelled");
      }
      public void cancel() {
        cancelled.countDown();
      }
    };
    Task spyTask = org.mockito.Mockito.spy(task);
    TaskRunner runner = new TaskRunner(spyTask, "job", "job_0", "instance", manager,
        SESSION_ID, mock(TaskStateModel.class));
    Thread thread = new Thread(runner);
    thread.start();
    try {
      Assert.assertTrue(started.await(2, TimeUnit.SECONDS));
      runner.timeout();
      thread.join(2000);
      Assert.assertFalse(thread.isAlive());
      verify(spyTask, times(1)).cancel();
      ArgumentCaptor<CurrentState> captor = ArgumentCaptor.forClass(CurrentState.class);
      verify(accessor).updateProperty(any(PropertyKey.class), captor.capture());
      Assert.assertTrue(captor.getValue().getPartitionStateMap().containsValue("TIMED_OUT"));
    } finally {
      cancelled.countDown();
    }
  }

  @Test(timeOut = 5000)
  public void testCancelAndTimeoutAfterTaskReturnsDoNotInterruptStateUpdate() {
    HelixManager manager = mock(HelixManager.class);
    when(manager.getSessionId()).thenReturn(SESSION_ID);
    HelixDataAccessor accessor = mockAccessor(SESSION_ID);
    Task task = mock(Task.class);
    when(task.run()).thenReturn(new TaskResult(TaskResult.Status.COMPLETED, "done"));
    TaskRunner runner = new TaskRunner(task, "job", "job_0", "instance", manager,
        SESSION_ID, mock(TaskStateModel.class));
    when(manager.getHelixDataAccessor()).thenAnswer(invocation -> {
      runner.cancel();
      runner.timeout();
      return accessor;
    });
    runner.run();
    verify(task, never()).cancel();
    verifyCompletedStateWasWritten(accessor);
  }

  @Test(timeOut = 5000)
  public void testManagerSessionChangedBeforeLiveInstanceOwner() {
    HelixManager manager = mock(HelixManager.class);
    when(manager.getSessionId()).thenReturn(NEW_SESSION_ID);
    HelixDataAccessor accessor = mockAccessor(SESSION_ID);
    when(manager.getHelixDataAccessor()).thenReturn(accessor);
    TaskStateModel stateModel = mock(TaskStateModel.class);
    TaskRunner runner = new TaskRunner(completedTask(), "job", "job_0", "instance", manager,
        SESSION_ID, stateModel);
    runner.run();
    Assert.assertEquals(runner.waitTillDone().getStatus(), TaskResult.Status.COMPLETED);
    verify(stateModel, never()).updateState(anyString());
    verify(accessor, never()).updateProperty(any(PropertyKey.class), any(CurrentState.class));
  }

  @Test(timeOut = 5000)
  public void testRetriesTerminalStateUpdateAfterTemporaryDisconnect() {
    HelixManager manager = mock(HelixManager.class);
    when(manager.getSessionId()).thenReturn(SESSION_ID);
    HelixDataAccessor accessor = mockAccessor(SESSION_ID);
    when(manager.getHelixDataAccessor())
        .thenThrow(new HelixException("not connected"))
        .thenReturn(accessor);
    TaskStateModel stateModel = mock(TaskStateModel.class);

    TaskRunner runner = new TaskRunner(completedTask(), "job", "job_0", "instance", manager,
        SESSION_ID, stateModel);
    runner.run();

    Assert.assertEquals(runner.waitTillDone().getStatus(), TaskResult.Status.COMPLETED);
    verify(manager, times(2)).getHelixDataAccessor();
    verifyCompletedStateWasWritten(accessor);
    verify(stateModel).updateState(TaskPartitionState.COMPLETED.name());
  }

  @Test(timeOut = 5000)
  public void testDoesNotWriteTaskStateAfterSessionChanges() {
    HelixManager manager = mock(HelixManager.class);
    when(manager.getSessionId()).thenReturn(SESSION_ID);
    HelixDataAccessor accessor = mockAccessor(NEW_SESSION_ID);
    when(manager.getHelixDataAccessor()).thenReturn(accessor);
    TaskStateModel stateModel = mock(TaskStateModel.class);

    TaskRunner runner = new TaskRunner(completedTask(), "job", "job_0", "instance", manager,
        SESSION_ID, stateModel);
    runner.run();

    Assert.assertEquals(runner.waitTillDone().getStatus(), TaskResult.Status.COMPLETED);
    verify(manager).getHelixDataAccessor();
    verify(stateModel, never()).updateState(anyString());
    verify(accessor, never()).updateProperty(any(PropertyKey.class), any(CurrentState.class));
  }

  @Test(timeOut = 5000)
  public void testWritesTerminalStateAfterTaskExecutorShutdown() {
    HelixManager manager = mock(HelixManager.class);
    when(manager.getSessionId()).thenReturn(SESSION_ID);
    HelixDataAccessor accessor = mockAccessor(SESSION_ID);
    when(manager.getHelixDataAccessor()).thenReturn(accessor);
    TaskStateModel stateModel = mock(TaskStateModel.class);
    when(stateModel.isShutdown()).thenReturn(true);

    TaskRunner runner = new TaskRunner(completedTask(), "job", "job_0", "instance", manager,
        SESSION_ID, stateModel);
    runner.run();

    Assert.assertEquals(runner.waitTillDone().getStatus(), TaskResult.Status.COMPLETED);
    verify(manager).getHelixDataAccessor();
    verifyCompletedStateWasWritten(accessor);
    verify(stateModel).updateState(TaskPartitionState.COMPLETED.name());
  }

  @Test(timeOut = 5000)
  public void testGivesUpWhenManagerNeverReconnects() {
    HelixManager manager = mock(HelixManager.class);
    when(manager.getSessionId()).thenReturn(SESSION_ID);
    when(manager.getHelixDataAccessor()).thenThrow(new HelixException("not connected"));
    TaskStateModel stateModel = mock(TaskStateModel.class);

    TaskRunner runner = new TaskRunner(completedTask(), "job", "job_0", "instance", manager,
        SESSION_ID, stateModel, 250);
    runner.run();

    Assert.assertEquals(runner.waitTillDone().getStatus(), TaskResult.Status.COMPLETED);
    verify(manager, org.mockito.Mockito.atLeastOnce()).getHelixDataAccessor();
    verify(stateModel, never()).updateState(anyString());
  }

  @Test(timeOut = 5000)
  public void testReturnsQuietlyWhenAccessorWaitIsInterrupted() throws InterruptedException {
    HelixManager manager = mock(HelixManager.class);
    when(manager.getSessionId()).thenReturn(SESSION_ID);
    when(manager.getHelixDataAccessor()).thenAnswer(invocation -> {
      throw new ZkInterruptedException(new InterruptedException("interrupted"));
    });
    TaskStateModel stateModel = mock(TaskStateModel.class);
    TaskRunner runner = new TaskRunner(completedTask(), "job", "job_0", "instance", manager,
        SESSION_ID, stateModel);
    AtomicBoolean interruptedAfterRun = new AtomicBoolean();
    Thread runnerThread = new Thread(() -> {
      runner.run();
      interruptedAfterRun.set(Thread.currentThread().isInterrupted());
    });

    runnerThread.start();
    runnerThread.join(4000);

    Assert.assertFalse(runnerThread.isAlive(), "runner should stop after the ZK wait is interrupted");
    Assert.assertTrue(interruptedAfterRun.get(), "runner should preserve its interrupted status");
    Assert.assertEquals(runner.waitTillDone().getStatus(), TaskResult.Status.COMPLETED);
    verify(manager, org.mockito.Mockito.atLeastOnce()).getHelixDataAccessor();
    verify(stateModel, never()).updateState(anyString());
  }

  @Test(timeOut = 5000)
  public void testSkipsStateUpdateAfterAccessorFailureWhileExecutorIsShutDown() {
    HelixManager manager = mock(HelixManager.class);
    when(manager.getSessionId()).thenReturn(SESSION_ID);
    when(manager.getHelixDataAccessor()).thenThrow(new HelixException("not connected"));
    TaskStateModel stateModel = mock(TaskStateModel.class);
    when(stateModel.isShutdown()).thenReturn(true);

    TaskRunner runner = new TaskRunner(completedTask(), "job", "job_0", "instance", manager,
        SESSION_ID, stateModel);
    runner.run();

    Assert.assertEquals(runner.waitTillDone().getStatus(), TaskResult.Status.COMPLETED);
    verify(manager).getHelixDataAccessor();
    verify(stateModel, never()).updateState(anyString());
  }

  @Test(timeOut = 5000)
  public void testSkipsStateUpdateWhenInterruptedDuringBackoff() throws InterruptedException {
    HelixManager manager = mock(HelixManager.class);
    when(manager.getSessionId()).thenReturn(SESSION_ID);
    CountDownLatch accessorAttempted = new CountDownLatch(1);
    when(manager.getHelixDataAccessor()).thenAnswer(invocation -> {
      accessorAttempted.countDown();
      throw new HelixException("not connected");
    });
    TaskStateModel stateModel = mock(TaskStateModel.class);
    TaskRunner runner = new TaskRunner(completedTask(), "job", "job_0", "instance", manager,
        SESSION_ID, stateModel, 5000);
    AtomicBoolean interruptedAfterRun = new AtomicBoolean();
    Thread runnerThread = new Thread(() -> {
      runner.run();
      interruptedAfterRun.set(Thread.currentThread().isInterrupted());
    });

    runnerThread.start();
    Assert.assertTrue(accessorAttempted.await(1, TimeUnit.SECONDS));
    runnerThread.interrupt();
    runnerThread.join(4000);

    Assert.assertFalse(runnerThread.isAlive(), "runner should stop after backoff is interrupted");
    Assert.assertTrue(interruptedAfterRun.get(), "runner should preserve its interrupted status");
    Assert.assertEquals(runner.waitTillDone().getStatus(), TaskResult.Status.COMPLETED);
    verify(manager, org.mockito.Mockito.atLeastOnce()).getHelixDataAccessor();
    verify(stateModel, never()).updateState(anyString());
  }

  @Test(timeOut = 5000)
  public void testLiveInstanceReadFailureDoesNotChangeCompletedTaskResult() {
    HelixManager manager = mock(HelixManager.class);
    when(manager.getSessionId()).thenReturn(SESSION_ID);
    HelixDataAccessor accessor = mock(HelixDataAccessor.class);
    PropertyKey.Builder keyBuilder = mock(PropertyKey.Builder.class);
    PropertyKey key = mock(PropertyKey.class);
    when(manager.getHelixDataAccessor()).thenReturn(accessor);
    when(accessor.keyBuilder()).thenReturn(keyBuilder);
    when(keyBuilder.liveInstance(anyString())).thenReturn(key);
    when(accessor.getProperty(eq(key))).thenThrow(new IllegalStateException("client closed"));
    TaskStateModel stateModel = mock(TaskStateModel.class);
    TaskRunner runner = new TaskRunner(completedTask(), "job", "job_0", "instance", manager,
        SESSION_ID, stateModel, 250);

    runner.run();

    Assert.assertEquals(runner.waitTillDone().getStatus(), TaskResult.Status.COMPLETED);
    verify(stateModel, never()).updateState(anyString());
    verify(accessor, never()).updateProperty(any(PropertyKey.class), any(CurrentState.class));
  }

  private static HelixDataAccessor mockAccessor(String sessionId) {
    HelixDataAccessor accessor = mock(HelixDataAccessor.class);
    PropertyKey.Builder keyBuilder = mock(PropertyKey.Builder.class);
    PropertyKey key = mock(PropertyKey.class);
    LiveInstance liveInstance = new LiveInstance("instance");
    liveInstance.getRecord().setEphemeralOwner(Long.parseUnsignedLong(sessionId, 16));
    when(accessor.keyBuilder()).thenReturn(keyBuilder);
    when(keyBuilder.liveInstance(anyString())).thenReturn(key);
    when(accessor.getProperty(eq(key))).thenReturn(liveInstance);
    when(keyBuilder.currentState(anyString(), anyString(), anyString())).thenReturn(key);
    when(keyBuilder.taskCurrentState(anyString(), anyString(), anyString())).thenReturn(key);
    when(accessor.updateProperty(eq(key), any(CurrentState.class))).thenReturn(true);
    return accessor;
  }

  private static void verifyCompletedStateWasWritten(HelixDataAccessor accessor) {
    ArgumentCaptor<CurrentState> stateCaptor = ArgumentCaptor.forClass(CurrentState.class);
    verify(accessor).updateProperty(any(PropertyKey.class), stateCaptor.capture());
    Assert.assertEquals(stateCaptor.getValue().getState("job_0"), TaskPartitionState.COMPLETED.name());
  }

  private static Task completedTask() {
    return new Task() {
      @Override
      public TaskResult run() {
        return new TaskResult(TaskResult.Status.COMPLETED, "done");
      }

      @Override
      public void cancel() {
      }
    };
  }
}
